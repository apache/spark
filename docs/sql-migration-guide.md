---
layout: global
title: "Migration Guide: SQL, Datasets and DataFrame"
license: |
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

* Table of contents
{:toc}

## Upgrading from Spark SQL 4.5 to 5.0

- Since Spark 5.0, the Spark Thrift Server refuses to start when `hive.server2.enable.doAs` is `true` and `hive.server2.authentication` verifies user identities (any recognized type other than `NONE`/`NOSASL`). It impersonates the connecting user for Hive metastore calls and driver-side file system access, but executor-side data access still runs as the server's own service identity, so storage-level permissions are checked against the service principal rather than the connecting user (SPARK-5159). Spark 4.4 and 4.5 log a warning for the same configuration. To restore the previous behavior, set `spark.sql.hive.thriftServer.allowIneffectiveDoAs` to `true`. Setting `hive.server2.enable.doAs` to `false` also starts the server, but note that it stops impersonating metastore calls as well, so it is not a no-op.
- Since Spark 5.0, Spark requires Java 21 or later. Users who ran Spark 4.x on Java 17 can see two differences that come from Java. The datetime pattern letter `F` is the aligned week of month instead of the aligned day of week in month (JDK-8282081). For example, `date_format(date '2019-12-31', 'F')` returns `5` instead of `3`. Converting a `FLOAT` or `DOUBLE` value to a string gives the shortest decimal that represents the value (JDK-4511638). For example, `CAST(CAST(4567890123456789 AS FLOAT) AS STRING)` returns `4.56789E15` instead of `4.5678899E15`. A cast from `FLOAT` or `DOUBLE` to `DECIMAL` goes through this string, so its result can change as well. For example, `CAST(1.0751133388005187E17D AS DECIMAL(38, 0))` returns `107511333880051870` instead of `107511333880051872`.

## Upgrading from Spark SQL 4.4 to 4.5

- Since Spark 4.5, enabling the [UUID preview](sql-ref-datatypes.html#uuid-type) with
  `spark.sql.uuidType.enabled=true` changes schema inference for raw
  [Parquet UUID columns](sql-data-sources-parquet.html#uuid-columns) from `BINARY` to `UUID`.
  To keep reading the 16 bytes in either mode, supply a binary schema at read time, for example
  `spark.read.schema("id BINARY").parquet(path)`. A cast from `UUID` to `BINARY` is unsupported.
  Unannotated binary columns keep their type. Use an explicit binary schema when reading a mix
  of UUID and unannotated fixed-length binary files. A catalog column declared as `UUID`
  requires the preview in every session that queries it.
- Existing `STRING` columns and the return type of `uuid()` are unchanged. Before migrating
  text identifiers, check for invalid values with `id IS NOT NULL AND TRY_CAST(id AS UUID) IS NULL`.
  Check for duplicate keys after conversion as well, since different spellings can become the same
  UUID. For clients that cannot read a UUID schema, expose `CAST(id AS STRING) AS id` in a query
  or view. Older Spark Connect clients have no automatic string fallback.
- Since Spark 4.5, `uuidv4`, `uuidv7`, `uuid_extract_version` and `uuid_extract_timestamp` are built-in functions of the UUID preview. Under the default function resolution order, an unqualified call to a temporary or persistent function with one of these names now resolves to the built-in first. With `spark.sql.uuidType.enabled=false` (the default), the call fails with `UNSUPPORTED_UUID_TYPE`. With the preview enabled, it calls the built-in instead. An unqualified table function call such as `SELECT * FROM uuidv7()` fails with `NOT_A_TABLE_FUNCTION` in either mode. To keep calling your function, qualify its name, for example `system.session.uuidv7()` for a temporary function or `spark_catalog.default.uuidv7()` for a persistent one.
- Since Spark 4.5, a map cast applies `spark.sql.mapKeyDedupPolicy` to its result, like the functions that build maps, unless Spark knows that its key cast keeps distinct keys distinct, as for integral widening, `INT` to `DOUBLE` or `BOOLEAN` to `INT`, or the keys cannot be compared, such as a struct with a `CALENDAR INTERVAL`. So a map cast whose key cast turns two keys into one, for example `CAST(map(1.2D, 1, 1.7D, 2) AS MAP<INT, INT>)`, fails with `DUPLICATED_MAP_KEY` under the default policy `EXCEPTION`, and returns `{1 -> 2}` under `LAST_WIN`. Previously, it returned a map with the key `1` twice, whose lookup returned the first value. This also applies to the casts Spark adds, for example to a `MAP<BIGINT, INT>` column in a `UNION` with a `MAP<DOUBLE, INT>` column, and to a cast from `VARIANT` to a map whose key collation can make distinct strings equal, such as `UTF8_LCASE`, and `variant_get` and `try_variant_get` with such a map type, as two field names of an object can then be equal: for example, `CAST(parse_json('{"a": 1, "A": 2}') AS MAP<STRING COLLATE UTF8_LCASE, INT>)` fails with `DUPLICATED_MAP_KEY` instead of returning both keys, and its `TRY_CAST` returns `NULL`. To restore the previous behavior, set `spark.sql.legacy.castMapAllowDuplicateKeys` to `true`.
- Since Spark 4.5, as `TRY_CAST` returns `NULL` when a map cast fails on a duplicate key, a `TRY_CAST` of a map whose key cast Spark does not know to keep distinct keys distinct, and whose keys can be compared, is nullable, also when the cast is otherwise an up-cast, for example from `MAP<BIGINT, INT>` to `MAP<DOUBLE, INT>`, whatever the value of `spark.sql.legacy.castMapAllowDuplicateKeys`. When the map cast fails in an array element, map value or struct field declared `NOT NULL`, the nearest array element, map value or struct field around it that can hold `NULL` becomes `NULL`, or the whole result when none can, which then makes the result nullable, for example from `STRUCT<m: MAP<BIGINT, INT> NOT NULL>` to `STRUCT<m: MAP<DOUBLE, INT> NOT NULL>`. The nullable result can also make a persisted view, other than one `WITH SCHEMA EVOLUTION` or `WITH SCHEMA TYPE EVOLUTION`, fail to resolve if its stored schema marks the result as a non-nullable array element, struct field or map value, until the view is recreated with `CREATE OR REPLACE VIEW`, and a streaming query started before Spark 4.3 that keeps the result in operator state fail its state schema check on restart.
- Since Spark 4.5, a comparison between row value constructors of the same degree, such as `(a, b) < (1, 3)`, compares the rows field by field, as in the SQL standard, so a NULL field makes the result NULL unless another field decides it: any unequal field for `=` and `<>`, and an earlier unequal field for `<`, `<=`, `>` and `>=`. For example, `(1, NULL) < (1, 3)` and `(1, NULL) = (1, 2)` return NULL, and `(1, NULL) < (2, 0)` returns true. This applies to `=`, `==`, `<>`, `!=`, `<`, `<=`, `>` and `>=`, and a star field such as `t.*` counts as the fields it expands to. Previously, the rows were compared as structs, which treat a NULL field as a value that sorts first, so `(1, NULL) < (1, 3)` returned true and `(1, NULL) = (1, 2)` returned false. Also, `(a, b) IS NULL` is true when every field is NULL, and `(a, b) IS NOT NULL` is true when no field is NULL, so `(1, NULL)` is neither. Previously, `(NULL, NULL) IS NULL` returned false and `(1, NULL) IS NOT NULL` returned true. Each pair of fields is now coerced on its own, and a `CHAR` field is compared with the padding of a comparison of that field alone, so results can also change for rows without NULL fields: for example, over a `CHAR(3)` column `c` holding `'a'`, `(c, 1) = ('a', 1)` now returns true, where the struct comparison compared the column's padded value `'a  '` with the unpadded `'a'` and returned false, and rows whose fields have different types, such as `(rand(), id) < (0.5, 3)`, no longer fail with a type mismatch. With `spark.sql.ansi.enabled` set to `false` and `spark.sql.legacy.typeCoercion.datetimeToString.enabled` set to `true`, every row value comparison, `=` and `<>` included, compares a string field with a `TIMESTAMP_LTZ` field as strings, as `<` does, so `('2024-01-02', 0) = (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0)` returns false, although `'2024-01-02' = CAST('2024-01-02' AS TIMESTAMP_LTZ)` returns true. Also, an integral field is never equal to a decimal literal with a fractional part, so `(CAST(0 AS BIGINT), 0) = (1E-30BD, 0)` returns false. SQL strings passed to DataFrame methods, such as `filter` and `selectExpr`, follow the new rules. Unchanged: `STRUCT` values (struct columns, `struct(...)`, `named_struct(...)` and structs built with the DataFrame API), `<=>`, `[NOT] IN`, `BETWEEN`, `CASE (a, b) WHEN`, the inner fields of nested row values, and the `MATCH_CONDITION` of an ASOF join. Generated column names change too, for example `((w, b) < (1, 3))` instead of `(named_struct(w, w, b, b) < named_struct(col1, 1, col2, 3))`. To keep a column name that does not depend on this change, give the comparison an alias, for example `SELECT (w, b) < (1, 3) AS lt`. A streaming query whose state depends on such a comparison, such as a stream-stream join on row value equality, which now joins on one key per field, can fail to restart from a checkpoint written by an earlier version, because its state schema has changed. A CHECK constraint or a generation expression of a Data Source V2 table that an earlier version stored with such a comparison, or with `IS [NOT] NULL` on a row value, is read with the new rules when a write checks or computes it from its SQL text. For example, a constraint `CHECK ((a, b) IS NOT NULL)` defined in the `CREATE TABLE` of an earlier version accepted every row, and a write of the row `(1, NULL)` now fails with `CHECK_CONSTRAINT_VIOLATION`. A generated column such as `g BOOLEAN GENERATED ALWAYS AS ((a, b) < (1, 3))` now computes NULL for the row `(1, NULL)`, where an earlier version computed `true`, so a write that provides the value an earlier version computed, such as a copy of the table's own rows, fails the generated column check. Setting `spark.sql.legacy.compareRowValuesAsStructs` to `true` in the session that runs the write reads them as before. To restore the previous behavior, set `spark.sql.legacy.compareRowValuesAsStructs` to `true`.
- Since Spark 4.5, `ALTER VIEW ... WITH SCHEMA` on a view in the session catalog keeps the default catalog, namespace and SQL configs stored with the view, which `CREATE VIEW` and `ALTER VIEW ... AS` capture from the session that runs them. Previously it replaced them with those of the session running the `ALTER VIEW ... WITH SCHEMA`, so the unchanged view text could read a same-named table from another namespace, or compute with another time zone or ANSI mode. As a result, a query that follows such an `ALTER VIEW` can now fail where it succeeded after the same `ALTER VIEW` in an earlier version: for example, a view created with ANSI mode on and altered from a session with ANSI mode off keeps raising `CAST_INVALID_INPUT` for an invalid cast, and a view whose own namespace no longer has a table it reads without naming a namespace keeps failing to find it. A view whose context an `ALTER VIEW ... WITH SCHEMA` of an earlier version already replaced keeps that context until it is recreated or redefined with `ALTER VIEW ... AS`. Views in other catalogs are not affected. To restore the previous behavior, set `spark.sql.legacy.viewSchemaModeChange.recaptureContext` to `true`.
- Since Spark 4.5, a subquery in an argument of the `CALL` statement fails analysis with the `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL` error, which names the invoked procedure. An `IN` or `EXISTS` subquery fails with `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY`, and an invalid subquery keeps its more specific error. Previously, a subquery that the optimizer could fold into a constant worked: for example, `CALL p((SELECT 5))` invoked the procedure with the value 5, and so did an uncorrelated `EXISTS` subquery. Pass the value to the procedure directly instead, as a literal or a variable, for example `CALL p(5)`. To restore the previous behavior, set `spark.sql.legacy.allowSubqueryInCallArguments` to `true`.
- Since Spark 4.5, Data Source V2 INSERT, INSERT OVERWRITE, CREATE TABLE AS SELECT and REPLACE TABLE AS SELECT return one row with `num_affected_rows` and `num_inserted_rows`; DELETE and UPDATE return one row with `num_affected_rows`; and MERGE returns one row with `num_affected_rows`, `num_updated_rows`, `num_deleted_rows` and `num_inserted_rows`. A count Spark does not know is -1. Commands on V1 tables are unchanged. Spark Connect JDBC drivers released before Spark 4.5 throw from `executeUpdate` for these commands after the write has committed, so retrying the statement repeats the write; `execute` still works. The Spark Connect JDBC driver of Spark 4.5 reports the `num_affected_rows` of any command that returns this column, including these commands, as its update count instead of as a ResultSet, and reports an unknown count as 0. To restore the previous behavior of returning no rows, set `spark.sql.legacy.emptyV2WriteCommandOutput` to `true`.
- Since Spark 4.5, a `LIMIT` or `OFFSET` that is not the root of the query (for example inside `CREATE TABLE AS SELECT`, `INSERT`, a `UNION ALL` branch or a join) selects rows by their position in the sorted input also when a generator such as `explode`, or a Python UDTF, whether called in a `LATERAL` join or with a `TABLE` argument, sits between the sort and the `LIMIT`/`OFFSET`. Previously it could keep arbitrary rows on a multi-executor cluster. This does not yet apply to a Hive UDTF when the query selects only the UDTF's output and no column of the rows it reads. To restore the previous behavior, set `spark.sql.legacy.orderingAwareLimitOffset.ignoreGenerate` to `true`.
- Since Spark 4.5, a `LIMIT` or `OFFSET` that is not the root of the query also selects rows by their position in the sorted input when that input is the cache of a global sort, for example after `CACHE TABLE t AS SELECT ... ORDER BY ...` or `df.orderBy(...).cache()`, also for a query that does not name the cache but reads it because it contains the cached query, or when the input is range partitioned and each partition is sorted by the range partitioning columns first, in the same order, direction and null ordering, for example `spark.range(0, 10, 1, 4)` or `repartitionByRange(4, col("a")).sortWithinPartitions(col("a"))`. Previously it could keep arbitrary rows of them. To restore the previous behavior, set `spark.sql.legacy.orderingAwareLimitOffset.ignoreSortedInputWithoutGlobalSort` to `true`.
- Since Spark 4.5, the range bounds of a global sort no longer depend on an internal RDD id, so a `TABLESAMPLE ... REPEATABLE` (or a seeded `Dataset.sample`) over an `ORDER BY` returns the same rows on every execution when the input data, its partitioning, the order of the rows within each of its partitions, the evaluated ORDER BY keys, the sort's post-shuffle partitions, and the final row order within each post-shuffle partition are unchanged. An unseeded nondeterministic sort expression can change those keys between executions even with unchanged input data. Rows produced by a join or aggregation may reach a downstream `ORDER BY` in a different order between executions, and adaptive execution can coalesce the sort's partitions differently when the number of cores changes; set `spark.default.parallelism` when the application starts, or set `spark.sql.adaptive.coalescePartitions.parallelismFirst` to `false`, to keep the coalescing fixed. Rows that tie on the sort key map to the same range partition, but their relative order within it can still change which rows a seeded sample selects. Range partition boundaries, and so which partition or output file a row lands in, can differ from earlier versions. To restore the previous behavior, set the Spark configuration `spark.rdd.rangePartitioner.legacySeedWithRddId` to `true` when the application starts, for example with `--conf`; it cannot be changed with `SET`.
- Since Spark 4.5, Spark preserves the order and grouping of filters in the query when planning Data Source V2 scans, excluding filters fully evaluated by the data source. Previously, scan planning could reorder or regroup these filters. This can affect query performance, which errors are raised, and the rows selected by seeded random expressions. Other optimizer rules may still rewrite filters. To restore the previous filter ordering and grouping, set `spark.sql.optimizer.preserveQueryFilterOrder.enabled` to `false`.
- Since Spark 4.5, `uniform(min, max)` with integral bounds returns each integer in the closed range `[min, max]` with equal probability. Previously, it truncated a value drawn from `[min, max)` toward zero, so it never returned a positive `max` or a negative `min` and returned `0` twice as often as other values when the range spanned zero. For example, `uniform(0, 1)` and `uniform(-1, 1)` previously returned `0` on every row, and `uniform(1, 6)` never returned `6`. Results for a given seed also differ from earlier versions. To restore the previous behavior, set `spark.sql.legacy.uniformIntegralTruncate` to `true`.
- Since Spark 4.5, `percentile_approx` and its alias `approx_percentile` correctly retain NaN observations and order them after all other numeric values when building and merging quantile summaries. Previously, NaN-containing inputs could produce incorrect percentile values depending on partition layout or summary compression. For example, with input partitions `[1, 2, 3, 4]` and `[NaN]` and accuracy `1000000`, requesting percentiles `[0, 0.5, 1]` now returns `[1, 3, NaN]` instead of `[1, 3, 4]`. Data derived from affected query results may need to be recomputed. The DataFrame `stat.approxQuantile` API continues to ignore NaN observations.
- Since Spark 4.5, a name in the body of a SQL function that is called in a subquery no longer resolves to a column of the query around the subquery. It resolves like a name in the body of a function that is called directly: to a parameter or a column of the body, or else to a session variable. For example, after `DECLARE VARIABLE v INT DEFAULT 100` and `CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN v`, `SELECT (SELECT f()) FROM VALUES (5) AS t(v)` returns 100 instead of 5. To restore the previous behavior, set `spark.sql.legacy.sqlFunctionBodyResolvesOuterReferences` to `true`.
- Since Spark 4.5, in a query with `GROUP BY` or with aggregate functions in its `SELECT` list, a correlated subquery in `ORDER BY` resolves a name against the columns of the `FROM` clause before the `SELECT` list, as a subquery in `HAVING` does. A column found this way takes precedence over a session variable or a SQL script variable of the same name; previously the subquery saw only the `SELECT` list, so such a name resolved to the variable. For example, for tables `t(k, c)` and `u(x, y)` and after `DECLARE VARIABLE c INT DEFAULT 1`, `c` in `SELECT k FROM t GROUP BY k ORDER BY sum((SELECT max(y) FROM u WHERE u.x = c))` now refers to the column `t.c` of each row instead of the variable, and `SELECT k FROM t GROUP BY k ORDER BY (SELECT max(y) FROM u WHERE u.x = c)` now fails with `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY`, because a correlated subquery is not allowed in `ORDER BY` outside an aggregate function. Some queries keep the previous behavior, for example a query with a window function in its `SELECT` list, with `SELECT DISTINCT`, or with a `HAVING` clause that uses an aggregate function or a grouping column that the `SELECT` list does not have. In `HAVING`, a subquery name that is ambiguous among the columns of the `FROM` clause now resolves to the column of that name in the `SELECT` list if there is exactly one; previously it resolved to a variable of that name or failed. With `ROLLUP`, `CUBE`, or `GROUPING SETS`, such a name can still resolve to a variable of that name, for example when the `HAVING` condition calls no function. To keep referring to a session variable, qualify its name, for example `session.c`. To restore the previous behavior, set `spark.sql.legacy.orderByAndHavingSubqueryOuterReferences` to `true`.
- Since Spark 4.5, `LIST FILES`, `LIST JARS` and `LIST ARCHIVES` in a session whose artifacts are isolated list the files, jars and archives added to the session and those added to the `SparkContext` outside of any session, such as with `--files`, `--jars` and `--archives`, but no longer those added by the other sessions, such as with `ADD FILE` or `SparkSession.addArtifact`. Previously, they listed those of every session. Artifacts are isolated by default, and always in the sessions of a Spark Connect server. Spark does not isolate them in `spark-shell`, in PySpark when PySpark creates the `SparkContext`, or in Scala and Java sessions whose builder enables Hive support, such as with `enableHiveSupport()`, so those sessions still list all of them. `SparkContext.listFiles`, `SparkContext.listJars` and `SparkContext.listArchives` are unchanged. To restore the previous behavior, set `spark.sql.legacy.listAllSessionsResources` to `true`.
- Since Spark 4.5, `kll_sketch_get_quantile_bigint`, `kll_sketch_get_quantile_float` and `kll_sketch_get_quantile_double` return `NULL` for an empty sketch by default, such as the sketch that `kll_sketch_agg_bigint`, `kll_sketch_agg_float` or `kll_sketch_agg_double` returns for a group whose values are all `NULL`, and their results are nullable. Previously, they failed with `KLL_INVALID_INPUT_SKETCH_BUFFER`. For example, `SELECT kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(v), 0.5) FROM VALUES (CAST(NULL AS BIGINT)) AS t(v)` now returns `NULL`. For an empty sketch, a rank outside [0, 1] now fails with `KLL_SKETCH_INVALID_QUANTILE_RANGE`, as it does for a non-empty sketch.

  A persisted view using schema binding or compensation can fail to read if its stored schema marks the getter's result as a non-nullable array element, struct field or map value. Recreate the view with `CREATE OR REPLACE VIEW` to use the new schema. Views using `WITH SCHEMA TYPE EVOLUTION` or `WITH SCHEMA EVOLUTION` can accept the new type.

  With the default settings, a multi-column `NOT IN` over quantile results can use a broadcast nested-loop join where it previously used an equi anti join. For a qualifying single-column `NOT IN`, the planner can choose a null-aware broadcast hash join regardless of the estimated size of the subquery result. To have such a query planned as an equi anti join again, rewrite it with an equality-based `NOT EXISTS`, which returns the same result when the compared values on both sides are guaranteed to be non-NULL. An equality join can also evaluate a projected getter in both a filter and the join-key projection.

  To restore the previous nullability and the error when a getter evaluates an empty sketch, set `spark.sql.legacy.kllSketchGetQuantile.failOnEmptySketch` to `true` before query analysis.
- Since Spark 4.5, `to_json`, `JSON_ARRAY`, `JSON_OBJECT`, `Dataset.toJSON` and the JSON data source write `BINARY` map keys in base64 by default, matching `BINARY` values. For example, `to_json(map(X'CAFE', 3))` returns `{"yv4=":3}` instead of using a JVM object identity such as `[B@6d806bfe` as the field name. With `sortKeys`, keys are ordered by their emitted names. Encoding complete keys can increase JSON size and memory usage or exceed a reader's field-name limit, including for debug-only output. To restore the previous short, lossy key representation, set `spark.sql.legacy.json.binaryMapKeyToString.enabled` to `true` (default `false`). `BINARY` values and other key types are unchanged. Previously written identity-based names cannot recover the original key bytes.
- Since Spark 4.5, an incremental update of a [Declarative Pipelines](declarative-pipelines-programming-guide.html) streaming table applies the column comments of the pipeline's declared or inferred schema to the table, as a full refresh and an update of a materialized view already do: a changed comment is applied, and a comment that this schema lacks on one of its columns or nested fields is removed, including a comment set directly on the table with `ALTER TABLE ... ALTER COLUMN ... COMMENT`. A column that remains on the table but is no longer in the pipeline's schema keeps its comment. Previously, an incremental update kept the table's existing column comments and ignored the pipeline's. When such a comment change sits on a struct field nested under consecutive arrays or maps, for example in a column of type `ARRAY<ARRAY<STRUCT<a: INT COMMENT 'c'>>>`, the update now fails with `PIPELINE_NESTED_COMPLEX_TYPE_COMMENT_CHANGE_UNSUPPORTED` instead of ignoring the change. Declaring a comment in the table's schema in the pipeline keeps it. To restore the previous behavior, set `spark.sql.legacy.pipelines.streamingTable.keepExistingColumnMetadata` to `true`. A comment change on a struct field under consecutive arrays or maps cannot yet be applied in place (SPARK-59188). With the default setting the update fails; with the legacy setting the change is ignored. The same error applies to materialized views and full refreshes, where it replaces the type-change error for such a comment change.
- Since Spark 4.5, the error condition `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` is renamed to `NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT`, and `NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION` is renamed to `NUMERIC_VALUE_OUT_OF_RANGE.WITH_ROUND_ATTEMPT`. The message of `NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT` no longer suggests setting `spark.sql.ansi.enabled` to `false`, because ANSI mode is on by default since Spark 4.0 and the `try_*` functions give the same protection as ANSI mode off; its `config` message parameter is gone as well, so `getMessageParameters()` no longer returns `config`. Results are unchanged: a cast from a string or a number to `DECIMAL`, and decimal arithmetic, still return `NULL` when ANSI mode is `false`, while a cast from a day-time or year-month interval to `DECIMAL` raises this error in every mode. The parent condition `NUMERIC_VALUE_OUT_OF_RANGE`, its other message parameters and SQLSTATE `22003` are unchanged. Code that matches `SparkThrowable.getCondition()` on the old condition names must match the new ones. With Spark Connect, a Scala client that predates SPARK-62109 (4.4 or earlier) rebuilds this error from its bundled `error-conditions.json`, which does not define the new condition names, and reports it as `INTERNAL_ERROR` with SQLSTATE `XX000` instead of `SparkArithmeticException` with SQLSTATE `22003`. Clients that include SPARK-62109 (4.5 and later), PySpark Connect clients and classic sessions keep SQLSTATE `22003`.
- Since Spark 4.5, `kll_merge_agg_bigint`, `kll_merge_agg_float` and `kll_merge_agg_double` without `k` return a sketch with the smallest `k` among the non-empty input sketches, so the result does not depend on the order or the partitioning of the input. Previously, the result took the `k` of the first input sketch that the aggregate read. To restore the previous behavior, set `spark.sql.legacy.kllMergeAgg.firstInputK` to `true`.
- Since Spark 4.5, a cast from `FLOAT`, `DOUBLE` or `DECIMAL` to an integral type that is pushed down to a JDBC data source truncates toward zero, as Spark does. Previously, PostgreSQL, Oracle, Snowflake, H2, and SQL Server for `MONEY` and `SMALLMONEY` columns rounded such casts, so pushed-down filters, aggregates and sort keys could return different results than Spark. On dialects without a mapping for the target type, these casts use the SQL type names `SMALLINT`, `INTEGER` and `BIGINT` instead of Spark's type names such as `long`, which databases rejected. MySQL receives only such casts from `DECIMAL` values that always fit the target type, and Spark evaluates the others, which MySQL rejected before and MariaDB rounded. Spark also evaluates these casts for JDBC URLs without a built-in dialect and for custom dialects that use the default `JdbcDialect.compileExpression` and don't override `JdbcDialect.truncateFractionalValue`. Casts between arrays whose element cast drops a fraction, which PostgreSQL rounded element by element, are no longer pushed down to PostgreSQL. Casts from `TIMESTAMP` and `TIME` values to numeric types, also as array elements, are no longer pushed down, except to Databricks. To restore the previous pushed-down SQL, set `spark.sql.legacy.jdbc.roundIntegralCastPushdown.enabled` to `true`.
- Since Spark 4.5, destination `SQLException`s from executor JDBC partition writes, including connection acquisition and write setup, are classified through the JDBC dialect. Spark driver connection and table setup keep their existing error propagation. A condition-based dialect can report `FAILED_JDBC.WRITE` (SQLSTATE `HV000`), while a more specific dialect mapping takes precedence. Dialects using the default legacy classifier keep their generic write failures unclassified, with the previous job-aborted `SparkException` wrapper. Source iterator failures and task cancellation are also unaffected. In classic JVM code, a `FAILED_JDBC.WRITE` `SparkRuntimeException` keeps the original `SQLException` as its cause; read the JDBC driver's message and SQLSTATE from that cause, and use `SparkThrowable` for the top-level condition and `HV000`. Classic PySpark exposes `getCondition()`, `getSqlState()`, and `getMessage()` on its captured exception but no public JDBC cause. Spark Connect projects `FAILED_JDBC.WRITE` to `FAILED_JDBC.UNCLASSIFIED` for every client because it does not negotiate error catalogs; its top-level error has `HV000` and a generated table message. `FetchErrorDetails` includes the JDBC driver's message in a cause entry but does not include its SQLSTATE as a structured field. Update handlers that catch `SparkException` or match the JDBC driver's message in the top-level text to use the condition and SQLSTATE available through their API. `HV000` alone does not distinguish a constraint violation from a transient database failure.
- Since Spark 4.5, `CREATE FUNCTION` for a persistent SQL function fails with `INVALID_TEMP_OBJ_REFERENCE` when the body or a parameter default uses a temporary function, including through another SQL function it calls. Earlier versions detected only some of these uses. They missed, for example, a call to a temporary table function, a call through an `IDENTIFIER` clause, a temporary generator in `LATERAL VIEW`, and a `session.`-qualified call in a CTE definition. Such a function previously succeeded at creation, and when called from a session without the temporary function, it failed or called another function of the same name instead. To restore the previous behavior, set `spark.sql.legacy.allowTempFunctionInPersistedSQLFunction` to `true`.
- Since Spark 4.5, `datediff` and `date_diff` with two date arguments fail with `DATETIME_OVERFLOW` when the number of days between the dates does not fit in an `INT`, regardless of `spark.sql.ansi.enabled`. Previously, the result silently wrapped around; for example, `datediff(date_from_unix_date(2147483647), date_from_unix_date(-1))` returned `-2147483648`. Subtracting a date from a date (for example `d1 - d2`) also fails with `DATETIME_OVERFLOW` instead of `java.lang.ArithmeticException` when the difference does not fit in the result. `try_subtract` on dates still returns `NULL` in this case. There is no configuration to restore the previous behavior of `datediff`. To get the previous result, use `unix_date(end) - unix_date(start)` with `spark.sql.ansi.enabled` set to `false`. To get `NULL` instead of the error, use `try_subtract(unix_date(end), unix_date(start))`.
- Since Spark 4.5, `BloomFilter.create` without a version builds a version 3 Bloom filter, which keeps the expected false positive probability of small filters. So do `DataFrameStatFunctions.bloomFilter` and runtime bloom filter joins. Earlier Spark versions cannot read such a filter, Spark Connect clients of those versions included. A version 2 filter cannot be merged with it either. To restore the previous behavior of `DataFrameStatFunctions.bloomFilter` and runtime bloom filter joins, set `spark.sql.legacy.bloomFilterAggregate.version` to `2`. To build a version 2 filter that merges with the ones `BloomFilter.create` built before, call `BloomFilter.create(BloomFilter.Version.V2, expectedNumItems, numBits, seed)` with the seed they were built with, 0 unless one was given. For a filter built from a false positive probability, `numBits` is `BloomFilter.optimalNumOfBits(expectedNumItems, fpp)`, with an `fpp` of 0.03 when none was given.
- Since Spark 4.5, when `spark.sql.datetime.java8API.enabled` is `true`, as Spark sets it by default in the spark-sql CLI and the Thrift server, a `TIMESTAMP` value in a filter, aggregate or other expression pushed down to a JDBC data source is written as wall-clock time in the JVM default time zone, the same zone as when the configuration is `false`. Previously, it was written in the session time zone (`spark.sql.session.timeZone`), so a query could return different rows with and without pushdown when the session and JVM time zones differ. The Oracle dialect was an exception: it wrote the value unquoted, so such pushed filters failed, and it now writes a `{ts '...'}` literal in the JVM default time zone. `JdbcDialect.compileValue` follows the same rule for a `java.time.Instant`, so a custom dialect that calls it may produce different SQL. The SQL Server dialect still writes it in the session time zone. Also, when the session and JVM time zones differ, Spark no longer pushes down a cast between a `TIMESTAMP` value and a `STRING`, `DATE` or `TIMESTAMP_NTZ` value, in either direction and for any value of `spark.sql.datetime.java8API.enabled`: Spark evaluates it in the session time zone, but the database uses no time zone, so such pushed filters could return different rows. Pushed aggregates, `GROUP BY` expressions, top-N sort orders and the whole query of a join pushed down to the database, its tables' filters included, are compiled on the driver, so a `TIMESTAMP` value in them is written in the driver's JVM default time zone, and whether such a cast is pushed down is decided with the driver's JVM default time zone; the driver's and executors' JVM default time zones must match for these results to match Spark's evaluation. To restore the previous behavior, set `spark.sql.legacy.jdbc.sessionZoneTimestampLiteral.enabled` to `true`; for the Oracle dialect this brings back the unquoted value, so its pushed `TIMESTAMP` filters fail again.
- Since Spark 4.5, `CREATE TABLE`, `REPLACE TABLE` and `ALTER TABLE ... ADD COLUMNS` store `TIMESTAMP` defaults for rows in files that lack the column with an explicit UTC offset. These rows now read the instant evaluated by the statement regardless of the session time zone or `spark.sql.timestampType`. Previously, a different reader time zone or a daylight-saving overlap could change the instant. For example, a default of `TIMESTAMP '2024-06-01 09:00:00'` added in `America/Los_Angeles` now reads as `2024-06-01 16:00:00` in `UTC`, rather than `09:00:00`. This also applies to `TIMESTAMP_LTZ(p)` and nested timestamps. Defaults for new inserts are unchanged; use an explicit offset to make them independent of the insert session. Existing metadata is not rewritten on upgrade.
- Since Spark 4.5, when the configuration `spark.sql.files.ignoreCorruptFiles` or the data source option `ignoreCorruptFiles` is `true`, a `SparkUpgradeException` raised while reading a file (for example `INCONSISTENT_BEHAVIOR_CROSS_VERSION` from a datetime pattern or value that only the legacy parser accepts, or from an ancient date or timestamp read under the `EXCEPTION` datetime rebase mode) fails the query instead of silently skipping the rest of the file, since it is not file corruption. To restore the previous behavior, set `spark.sql.legacy.files.ignoreCorruptFilesSkipsUpgradeErrors` to `true`.
- Since Spark 4.5, `CAST`, `TRY_CAST` and DataFrame casts from `VARIANT` to a type with a non-nullable nested struct field, or a non-nullable array element or map value of a type other than `VARIANT` (for example `STRUCT<id: BIGINT NOT NULL>`), fail analysis, even when the JSON values are all present. So do casts whose source contains a `VARIANT` as a struct field, array element or map value, for example `CAST(named_struct('v', payload) AS STRUCT<v: STRUCT<id: BIGINT NOT NULL>>)`; these report the generic `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION` error. Previously a missing key or a JSON null put NULL into that non-nullable slot, which was then read as a value such as `0` or written into a `NOT NULL` column. Cast to the nullable type, or use `variant_get`, instead. To restore the previous behavior, set `spark.sql.legacy.variant.allowCastToNonNullableTarget` to `true`.
- Since Spark 4.5, Data Source V2 push-down no longer pushes time-zone-dependent casts and datetime field extractions (for example `hour(ts)` or `dayofmonth(ts)` of a `TIMESTAMP` column) when the session time zone differs from the JVM default time zone, so Spark evaluates them in the session time zone instead of the source evaluating them in its own zone. The decision compares the session time zone's rules with the default time zone of the JVM that plans the query (the driver), so a deployment whose executors run in a different JVM time zone than the driver can still read wrong rows or lose a valid push-down. A command whose condition has to reach the source cannot evaluate it in Spark: a `DELETE` on a Data Source V2 table that does not support row-level operations, and an overwrite by condition (`DataFrameWriterV2.overwrite`, `INSERT INTO ... REPLACE WHERE`), whose condition contains such an expression now fail to plan with the error `Exec update failed: cannot translate expression to source filter`. To restore the previous behavior, set `spark.sql.legacy.dataSource.pushDownDatetimeIgnoringTimeZone` to `true`. For a JDBC source, a cast between a `TIMESTAMP` value and a `STRING`, `DATE` or `TIMESTAMP_NTZ` value is then pushed only when `spark.sql.legacy.jdbc.sessionZoneTimestampLiteral.enabled` is also `true`.
- Since Spark 4.5, Data Source V2 push-down no longer pushes a `DECIMAL` division, or a `DECIMAL` addition, subtraction or multiplication whose result Spark rounds to a smaller scale than its exact result (see `spark.sql.decimalOperations.allowPrecisionLoss`), in ANSI mode. Spark rounds such a result to the scale of its result type, while a source computes it with its own scale, so a pushed filter such as `WHERE total / 3 = 0.833333` on a JDBC table could return different rows than Spark. Spark now evaluates these expressions after the scan, so the filters, aggregates and top-N sorts that contain them are no longer pushed down. Exact decimal arithmetic and arithmetic on other types are still pushed down. A `DELETE` on a Data Source V2 table that does not support row-level operations, and an overwrite by condition (`DataFrameWriterV2.overwrite`, `INSERT INTO ... REPLACE WHERE`), whose condition contains such an expression now fail to plan with the error `Exec update failed: cannot translate expression to source filter`. To restore the previous behavior, set `spark.sql.legacy.dataSource.pushDownDecimalArithmeticIgnoringResultScale` to `true`.
- Since Spark 4.5, unqualified names in a metric view's source (an asset source, a SQL source, or a subquery in its filter) resolve in the catalog and namespace the metric view was created in, and the source is analyzed with the SQL configs captured when the metric view was created, as for regular views. Previously these names resolved in the current catalog and namespace of the querying session, so after `USE other` a metric view over `t` read `other.t`. Temporary views and temporary functions are no longer visible in the source or its filter: creating a metric view whose source or filter calls a temporary function now fails with `INVALID_TEMP_OBJ_REFERENCE`, and an existing metric view that does so can no longer be read. Dimension and measure expressions can still use temporary functions. To analyze the source with the current session's SQL configs instead, set `spark.sql.legacy.useCurrentConfigsForView` to `true`; this does not restore the previous name resolution.
- Since Spark 4.5, a view `WITH SCHEMA TYPE EVOLUTION` reads a CHAR or VARCHAR column with the type that its query returns, as a view `WITH SCHEMA EVOLUTION` does. Previously it kept the CHAR/VARCHAR type stored with the view. For example, after the table was recreated with a `CHAR(10)` column instead of `CHAR(5)`, the view still read the column as `CHAR(5)` while it returned values padded to 10 characters, so a comparison such as `k = 'ab'` could silently return no rows, and a table created with CTAS over the view got a `CHAR(5)` column holding longer values. This also applies to a view created `WITH SCHEMA EVOLUTION` with a column list, which Spark creates `WITH SCHEMA TYPE EVOLUTION`, and to such a view created by an earlier version that stored `STRING` for a CHAR/VARCHAR column of its query. As with a view `WITH SCHEMA EVOLUTION`, `DESCRIBE TABLE` of a view `WITH SCHEMA TYPE EVOLUTION` can still show the stored type.
- Since Spark 4.5, `SELECT * EXCEPT` and the `|> DROP` pipe operator keep a `NULL` struct column `NULL` when they exclude some of its fields. Previously, they returned a struct whose remaining fields were `NULL`. For example, if `s` of type `STRUCT<a: INT, b: INT>` is `NULL`, `SELECT * EXCEPT (s.a)` now returns `NULL` instead of `{"b":null}`, and the result column is nullable. Excluding every field of a struct still returns an empty struct, even if the struct is `NULL`. The guard follows the struct column's nullability before `ROLLUP`, `CUBE` or `GROUPING SETS` is applied, so a struct column that is not nullable still returns a struct of `NULL` fields in the rows where a grouping set leaves it out. Because the rebuilt struct now depends on whether the struct is `NULL`, a query that groups by the struct's remaining fields, such as `SELECT * EXCEPT (s.a) FROM t GROUP BY s.b`, fails with `MISSING_AGGREGATION`; add `s IS NULL` to the `GROUP BY` clause, together with the `IS NULL` test of each nested struct that the exclusion rebuilds and that keeps some of its fields, such as `s.x IS NULL` for `SELECT * EXCEPT (s.x.y)`. Adding `s` itself also makes the query valid, but the query then also groups by the excluded fields, so rows that differ only in an excluded field are no longer combined. A struct rebuilt inside another rebuilt struct, such as `user` for `SELECT * EXCEPT (payload.user.ssn)`, also becomes a nullable field, so a persisted view created by an earlier version with such an exclusion, or one that passes a rebuilt struct to `struct()`, `named_struct()`, `array()` or `map()`, fails to resolve; recreate the view, or alter it to `WITH SCHEMA EVOLUTION` or `WITH SCHEMA TYPE EVOLUTION`. There is no configuration to restore the previous behavior, because it returned a struct for a `NULL` input. See also the [Structured Streaming migration guide](streaming/ss-migration-guide.html) for stateful queries.
- Since Spark 4.5, a `UNION` of `VARCHAR` columns of different lengths (with matching effective collations) has the widest `VARCHAR` length, and so do recursive CTEs and streaming unions. This also applies to `VARCHAR` nested in arrays, maps and structs whose types differ in nothing but their `VARCHAR` lengths, struct field names and nullability; a nested type that differs in anything else, such as a `CHAR` field of another length, keeps the first `SELECT`'s declared type, as does one with a `TIMESTAMP` field under `spark.sql.timestampType=TIMESTAMP_NTZ` or a struct field name with special characters, such as `a.b`. Previously it had the `VARCHAR` length of its first `SELECT`, so a table or view created from it, as in `CREATE TABLE u AS SELECT v FROM t3 UNION ALL SELECT v FROM t10`, could be declared shorter than the values it holds. A Data Source V2 write of a union whose `VARCHAR` length is widened this way, into a column declared with the first `SELECT`'s shorter `VARCHAR` length, now checks the lengths, so it fails with `EXCEED_LIMIT_LENGTH` or trims excess trailing spaces, where it used to store the longer values. A `UNION` in which any `SELECT` does not return a `VARCHAR`, such as a `STRING` column, a `CHAR` column or a `NULL` literal, still has the first `SELECT`'s declared type, however the union is nested. To restore the previous behavior, set `spark.sql.legacy.union.varcharFirstChildLength` to `true`.
- Since Spark 4.5, adding a number of days to a date or subtracting it from one fails with `DATETIME_OVERFLOW` when the number of days since 1970-01-01 in the result does not fit in an `INT`, regardless of `spark.sql.ansi.enabled`. This applies to `date_add`, `date_sub` and `dateadd`, and to adding or subtracting an integer or an `INTERVAL DAY` value, for example `date + 1`, `date - 1` and `date + INTERVAL '1' DAY`. Previously, the result silently wrapped around; for example, `date_add(DATE'2020-01-01', 2147483647)` returned a date in year -5877591. A `RANGE` window frame ordered by a `DATE` column with an integer or an `INTERVAL DAY` offset now computes its boundaries without overflow. Previously, a boundary past the end of the `DATE` range wrapped around, so a frame such as `RANGE BETWEEN CURRENT ROW AND 2147483647 FOLLOWING` gave wrong results. There is no configuration to restore the previous behavior. To get `NULL` instead of the error, use `try_add` or `try_subtract`, for example `try_add(d, 2147483647)` or `try_subtract(d, INTERVAL '1' DAY)`; they returned the wrapped date before.
- Since Spark 4.5, a view in a [`ViewCatalog`](sql-v2-data-sources.html#viewcatalog) reads its CHAR and VARCHAR columns as strings with CHAR/VARCHAR semantics, as a view in the session catalog does, unless `spark.sql.preserveCharVarcharTypeInfo` or `spark.sql.charVarchar.standardSemantics.enabled` is true. Previously these columns kept their CHAR and VARCHAR types: collecting one through the Scala or Java Dataset API failed with `UNSUPPORTED_DATA_TYPE_FOR_ENCODER`, while Spark Connect and PySpark returned it typed CHAR or VARCHAR; every query on a view created `WITH SCHEMA BINDING` over a table's CHAR or VARCHAR columns failed with `CANNOT_UP_CAST_DATATYPE`, and on one created `WITH SCHEMA EVOLUTION` or `WITH SCHEMA TYPE EVOLUTION` with `FAILED_UPDATE_VIEW_SCHEMA`; and a filter such as `c = 'ab'` on a `CHAR(5)` column did not match the stored `'ab   '`. Because the type of these columns changes, a streaming query that keeps such a column in its state fails to restart from a checkpoint written by an earlier version, with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` when the column is in the state key (such as a streaming aggregation grouped by it) and `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` when it is only in state values (such as an aggregation buffer). Restart such a query from a new checkpoint, or set `spark.sql.legacy.keepCharVarcharTypesInV2Views` to `true` to keep the previous types.
- Since Spark 4.5, a write into a Data Source V2 table, such as `INSERT` or `CREATE TABLE AS SELECT`, applies the `CHAR` and `VARCHAR` length checks to the values written to such columns even when the query declares the same types as the table, as an `INSERT` into a file source table does. This also applies under `spark.sql.storeAssignmentPolicy=LEGACY`, and to a `UNION` under `spark.sql.legacy.union.varcharFirstChildLength`. Previously such a write stored values longer than the declared length, such as those of a table whose files hold longer values or of a `UNION` with a `STRING` `SELECT`; it now fails with `EXCEED_LIMIT_LENGTH` or trims excess trailing spaces. There is no configuration to restore the previous behavior.
- Since Spark 4.5, a view column that has a comment in the column list of `CREATE VIEW`, as in `CREATE VIEW v (k COMMENT 'text') AS SELECT c FROM t`, keeps the CHAR/VARCHAR type of the query column, as a column without a comment does. Previously it became `STRING`: `DESCRIBE` showed `string`, and comparisons against it were not padded and could silently return no rows. This applies to temporary, global temporary and permanent views, including views in a [`ViewCatalog`](sql-v2-data-sources.html#viewcatalog). A table created from such a view with `CREATE TABLE ... AS SELECT` or `saveAsTable` also gets `CHAR(n)`/`VARCHAR(n)` columns instead of `STRING`, so later inserts are length-checked (`EXCEED_LIMIT_LENGTH`) and CHAR values are padded. To keep `STRING`, cast the column in the view query, for example `CAST(c AS STRING)`. Permanent views created by an earlier version keep the `STRING` type they stored until they are recreated with `CREATE OR REPLACE VIEW` and the same column list, except views `WITH SCHEMA TYPE EVOLUTION` (including views created `WITH SCHEMA EVOLUTION` with a column list), which now take the CHAR/VARCHAR type of their query.
- Since Spark 4.5, `collect_set`, `collect_union`, `mode` and the pandas API on Spark `mode`, as aggregate and as window functions, and aggregate functions with `DISTINCT` over a Variant argument, such as `count(DISTINCT v)`, compare Variant values by value instead of by their binary encoding. Equal values with different encodings, such as `1`, `1.0` and `1.00`, or two objects that list the same fields in a different order, count as one value. For example, over the Variant values `1`, `1.0`, `1.00`, `2` and `2`, `size(collect_set(v))` returns `2` instead of `4`, and `mode(v)` returns `1` instead of `2`. These functions return the Variant values that they read from a column in one canonical encoding, in which, for example, the decimal `1.0` is the integer `1`. They fail with `MALFORMED_VARIANT`, `UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT`, `VARIANT_DUPLICATE_KEY` or `VARIANT_CONSTRUCTOR_SIZE_LIMIT` on a Variant value that cannot be converted to that encoding, such as a value that another engine wrote with a type that Spark does not define. Previously, they returned such a value. To restore the previous behavior, set `spark.sql.optimizer.insertVariantCanonicalization.enabled` to `false`. A streaming query that restarts from a checkpoint written by an earlier version keeps the previous behavior.
- Since Spark 4.5, an error raised by an argument of `try_add`, `try_subtract`, `try_multiply`, `try_divide` or `try_mod` over datetime, interval or string operands, or of `try_to_binary`, `try_aes_decrypt`, `try_to_time` or `try_make_timestamp_ntz` with a date and a time, fails the query, as it already did for numeric operands of the arithmetic functions. Previously, such an error became `NULL`. For example, with `spark.sql.ansi.enabled` set to `true`, `try_add(DATE'2024-01-10', CAST('n/a' AS INT))` now fails with `CAST_INVALID_INPUT` instead of returning `NULL`, and so does `try_add(DATE'2020-01-01', size(array(CAST(i AS TINYINT))))` for an `INTERVAL SECOND` value `i` that overflows `TINYINT`. The functions' own failures still return `NULL`: an overflow, a zero divisor, an input that cannot be converted or decrypted, or a string that cannot be parsed. No configuration restores the previous behavior. To keep `NULL` where the failing `CAST` is itself the argument, as in the first example, use `try_cast` instead of `CAST`; where the cast's result goes through another function first, as in the second example, `try_cast` changes that function's input instead: `try_add(DATE'2020-01-01', size(array(try_cast(i AS TINYINT))))` returns `DATE'2020-01-02'`, because `size` counts the `NULL` element. An argument error that is not a cast needs its own handling, for example `try_element_at` instead of `element_at`. The auto-generated column names of `try_to_time(x)` and `try_make_timestamp_ntz(d, t)` change from `try_to_time(to_time(x))` and `try_make_timestamp_ntz(make_timestamp_ntz(d, t))` to `try_to_time(x)` and `try_make_timestamp_ntz(d, t)`. Also, `try_cast` from `DATE` to a timestamp type, and between the `TIMESTAMP` and `TIMESTAMP_NTZ` types, is nullable even for a non-nullable input, and returns `NULL` instead of a wrong value when the conversion overflows. So is a `try_cast` whose target type has such a conversion in a map key, or in an array element, map value or struct field declared `NOT NULL`, if every array element, map value and struct field enclosing it is declared `NOT NULL` too, because the whole result becomes `NULL` when the conversion overflows. A streaming query whose stateful operator, such as an aggregation, is keyed on such a cast of a non-nullable column, and whose checkpoint was started before Spark 4.3 or with `spark.sql.streaming.statefulOperator.alwaysNullableOutput.enabled` set to `false`, fails to restart with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`; start it from a new checkpoint. Likewise, a persisted view created by an earlier version, other than one `WITH SCHEMA EVOLUTION` or `WITH SCHEMA TYPE EVOLUTION`, fails to read if its stored schema marks such a cast's result as a non-nullable array element, struct field or map value; recreate the view with `CREATE OR REPLACE VIEW` to use the new schema. More generally, when a conversion of `try_cast` fails in a map key, or in an array element, map value or struct field that its target type declares `NOT NULL`, such as a `DATE` that overflows a `TIMESTAMP` field or an `INT` that overflows a `TINYINT` field declared `NOT NULL`, the nearest enclosing value that can be `NULL` becomes `NULL`, or the whole result when there is none. Previously, the key, element, value or field held a `NULL` that the query could return as a default value, such as the epoch or `0`.
- Since Spark 4.5, when a name in `HAVING`, in `ORDER BY` over an aggregation, or in a DataFrame filter after `groupBy` is also a column of the aggregation's input that is neither grouped nor aggregated, and Spark resolves the name to a `SELECT` alias, an outer column or a session variable of a different type, the expression is type-coerced for the type of what the name resolves to. Previously, it kept the casts derived from the input column's type, which could narrow the value and drop or keep the wrong groups. For example, `SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING v >= 2.5` now returns `[1, 2.5]` and `[2, 4.0]` instead of only `[2, 4.0]`. A field, element or key extracted from such a name, such as `s['a']` or `m[0]`, is likewise extracted from what the name resolves to. Previously it was extracted as from the input column, which could read another field of a struct alias whose fields come in another order than the column's, or fail for a map alias that shadows an array column. A query that is valid only with the old casts now fails at analysis, as it does when it refers to the alias, outer column or variable directly. For example, `SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING (v & 1L) = 0` fails with `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES`. Some queries keep the previous behavior, such as some of those whose parameter markers the analyzer rather than the parser binds, as under `spark.sql.legacy.parameterSubstitution.constantsOnly`, and, for the extraction, some whose `HAVING` over `ROLLUP`, `CUBE` or `GROUPING SETS` also names a grouping column or grouping expression. To restore the previous behavior, set `spark.sql.legacy.keepInputColumnCoercionOnReResolution` to `true`.
- Since Spark 4.5, `regexp_replace` keeps the original bytes of a `STRING` value that is not valid UTF-8 in the text outside the matches and in the groups the replacement references, instead of replacing each ill-formed byte sequence there with U+FFFD, and returns the input unchanged when nothing matches or the position is past the end of the string. In the same way, `split`, `regexp_extract`, `regexp_extract_all`, `regexp_substr` and `mask`, and `str_to_map`, `split_part` and `translate` under the `UTF8_BINARY` collation, keep the original bytes in the text they return. Their results can therefore be invalid UTF-8: `validate_utf8` fails on such a result with `INVALID_UTF8_STRING` where it returned a value before, `is_valid_utf8` returns `false` and `try_validate_utf8` returns `NULL`. To get valid UTF-8, apply `make_valid_utf8` to the result. For example, `regexp_replace(CAST(X'4A6F73E9' AS STRING), 'x', 'y')` returned the bytes `4A6F73EFBFBD` and now returns `4A6F73E9`.
- Since Spark 4.5, a DataFrame `pivot` without explicit values counts the rows of a `STRING` pivot value that is not valid UTF-8, such as one cast from `BINARY`, or of an `ARRAY` pivot value that holds such a string, under that value's column. Previously such a value got a column that its rows were not counted in, so values that decode to the same text, such as `X'61FF'` and `X'61FE'` cast to `STRING`, got two columns named by that text that both stayed empty; each column now holds its own value's result. A `pivot` without explicit values over an `ARRAY` of `STRING` whose elements cannot be null, such as the result of `split`, failed with `PIVOT_VALUE_DATA_TYPE_MISMATCH` instead, and now runs.
- Since Spark 4.5, an array subscript with a `BIGINT` index outside the range of `INT`, such as `arr[4294967296L]`, fails with `INVALID_ARRAY_INDEX` when `spark.sql.ansi.enabled` is `true`, like any other index that addresses no element. This also applies to `Column.getItem` in the DataFrame API. Previously, the index wrapped around modulo 2^32, so the subscript silently returned an element of the array; for example, `array(1, 2, 3)[4294967296L]` returned `1` and `array(1, 2, 3)[-4294967294L]` returned `3`. `INVALID_ARRAY_INDEX` also reports such an index as given, where it reported the wrapped value before; for example, `-1` for `array(1, 2, 3)[9223372036854775807L]`. Data derived from affected query results may need to be recomputed. The behavior with `spark.sql.ansi.enabled` set to `false` is unchanged: the index still wraps around. To get `NULL` instead of the error, use `get(arr, try_cast(index AS INT))`.
- Since Spark 4.5, a scalar or aggregate function from a DataSource V2 function catalog fails with `INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX` when it is called with `WITHIN GROUP (ORDER BY ...)`, because such a function cannot order its input. Previously, the ordering was silently ignored. Removing the clause gives the previous result. To restore the previous behavior, set `spark.sql.legacy.v2Functions.ignoreOrdering` to `true`.
- Since Spark 4.5, in a `PIVOT` clause or `Dataset.groupBy(...).pivot(...)` where some aggregate returns a value that is not numeric or boolean, `array_agg`, `collect_list` and `collect_set` with `RESPECT NULLS`, `any_value` without `IGNORE NULLS`, and user-defined and DataSource V2 aggregate functions see only the values of the rows of their pivot value. Previously, `array_agg`, `collect_list` and `collect_set` also collected a `NULL` for each row of another pivot value in the group, `any_value` could return the `NULL` of such a row, and user-defined and DataSource V2 aggregate functions received a `NULL` input for each such row. For example, `SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v) PIVOT (array_agg(v) RESPECT NULLS FOR k IN (1, 2))` now returns `["a"]` and `["b"]` instead of `["a",null]` and `[null,"b"]`. To restore the previous behavior, set `spark.sql.legacy.pivot.keepNullsOfOtherPivotValues` to `true`. See also the [Structured Streaming migration guide](streaming/ss-migration-guide.html) for stateful queries.
- Since Spark 4.5, `IDENTIFIER(...)` followed by `WITHIN GROUP (ORDER BY ...)` is a call of a function named `IDENTIFIER`, which fails with `UNRESOLVED_ROUTINE`, as it already was with `DISTINCT`, `FILTER`, `IGNORE NULLS`, `RESPECT NULLS` or `OVER`. Previously, the `WITHIN GROUP` clause was silently ignored and the identifier was read as a column. Removing the clause gives the previous result. To restore the previous behavior, set `spark.sql.legacy.identifierClause.ignoreWithinGroup` to `true`.
- Since Spark 4.5, in SQL scripting, a `SQLEXCEPTION` or `NOT FOUND` handler stays in effect when a later handler in the same compound statement is declared only for other condition values; previously, that later declaration discarded it. Declaring a second `SQLEXCEPTION` or `NOT FOUND` handler in one compound statement therefore fails with `DUPLICATE_EXCEPTION_HANDLER.CONDITION` even when handlers for other condition values are declared between the two; previously, only adjacent duplicates failed, and a separated second handler replaced the first one. To run such a script, remove one of the two handlers.
- Since Spark 4.5, in SQL scripting, when a handler body uses a variable name that the body does not declare and that several blocks enclosing the handler declaration declare, the name resolves to the innermost of these declarations; previously, it resolved to the outermost of these declarations that are in the same script or enclosing handler body as the innermost one. A name qualified with the label of the block that declares it still reaches the variable of that block.
- Since Spark 4.5, in SQL scripting, when an inner handler, declared in the body of an outer handler, raises an error in its body that the body does not handle, a handler declared in a block of the outer handler's body that encloses the block declaring the inner handler can handle the error. Previously, the handlers declared in the bodies of other handlers were skipped, and only a handler declared in a block of the script that encloses the blocks declaring all running handlers could handle it.
- Since Spark 4.5, in SQL scripting, when an `EXIT` handler that is declared outside the body of a handler handles an error raised in that body, completing the `EXIT` handler leaves the compound statement that declares it, and the bodies of the other handlers that were running inside that compound statement do not resume. Previously, that compound statement was not left: those handlers ended one after the other as if each had completed, and the remaining statements of the compound statement still ran.
- Since Spark 4.5, a `SET VAR` of a session variable that was redeclared with another type by `DECLARE OR REPLACE VARIABLE` after the statement was analyzed fails with `VARIABLE_TYPE_CHANGED` and assigns no variable; previously, it completed and restored the type and the default value that the variable had when the statement was analyzed. A variable redeclared with the same type keeps the default value of the new declaration.
- Since Spark 4.5, a V2 scan partitioned by a transform with literal parameters and a single column argument, such as `truncate(col, n)`, reports that partitioning as it does for `bucket(n, col)`, unless a parameter is or contains a `FLOAT` or `DOUBLE`, or the sort of the scan's partition keys cannot compare or hash the transform's results, such as a `VARIANT`. Other than for `bucket`, it also does not when the column's equal values can be stored differently: when the column is or holds a `FLOAT` or `DOUBLE`, or a string whose collation does not compare by binary equality, such as `UTF8_LCASE` or `UTF8_BINARY_RTRIM`, at any depth, for example as a struct field, an array element, a map key or value, or the underlying type of a user-defined type. Joins, aggregates and windows over such a scan can skip their shuffle, and then run with one partition per partition key instead of `spark.sql.shuffle.partitions`. Previously, such a scan reported no partitioning, so these operators shuffled it. To restore the previous behavior, set `spark.sql.sources.v2.bucketing.enabled` to `false`. That drops every V2 scan's reported partitioning, not only these, so it also turns off storage-partitioned joins over `identity`, `bucket` and other transforms, and the aggregates and windows that skip their shuffle over any partitioned V2 scan.

## Upgrading from Spark SQL 4.3 to 4.4

- Since Spark 4.4, a comparison of two decimals, or of an integral and a decimal, whose least common type needs more than 38 digits compares the original values exactly. Previously, Spark cast both operands to that type, which keeps the integral digits and drops fraction digits, so it rounded the operand with more fraction digits half-up before comparing: `CAST(1.0005 AS DECIMAL(38, 6)) = CAST(1.001 AS DECIMAL(38, 3))` returned `true`, and now returns `false`. This applies to `=`, `<=>`, `<>`, `<`, `<=`, `>`, `>=`, and the expressions built on them, such as `BETWEEN`, `NULLIF`, `CASE`, join keys, `IN` lists, single-column `IN` subqueries and `map_contains_key`. It does not apply to an operand that is nondeterministic, such as `rand()`, or to an operand of `=`, `<=>`, `<>`, `IN` or `map_contains_key` that holds a subquery, except the first argument of `BETWEEN` and `NULLIF`, which they evaluate once and compare exactly in both cases. An `IN` list with such an operand, as its value or as one of its items, keeps the previous rounding comparison for all of its items. Nor does it apply to `array_contains`, to multi-column `IN` subqueries, or to decimals nested in structs, arrays or maps. The result types of `UNION`, `COALESCE` and `CASE` do not change. A statement that raises an error when such a comparison is not true, such as `assert_true`, `raise_error` in a `CASE` branch, or a `CHECK` constraint, can now fail on rows whose operands were equal only after rounding. A `DELETE`, an `INSERT INTO ... REPLACE WHERE` or a `DataFrameWriterV2.overwrite` whose condition holds such a comparison in which the operand with more fraction digits is not a constant can now fail with `Exec update failed: cannot translate expression to source filter` on a table that deletes or overwrites rows only by filter. No configuration restores the previous comparison: to keep it, cast the operand with more fraction digits to the common type, as in `CAST(a AS DECIMAL(38, 3)) = b`. A `CHECK` constraint or a generated column defined with an earlier version keeps the previous rounding comparison when its catalog returns the expression that Spark stored for it: the constraint keeps enforcing it, and a write in which Spark fills or checks the generated column keeps computing it. Dropping the constraint and adding it again makes it compare exactly, and so does defining the generated column again in a `CREATE TABLE` or `REPLACE TABLE` statement; `CREATE TABLE LIKE` copies the stored expression, so a table created that way keeps the previous comparison.
- Since Spark 4.4, reading a struct, array or map column that holds a `CHAR` or `VARCHAR` field reports the nested fields, array elements and map values that the table declares `NOT NULL` as `NOT NULL`, and writing a `NULL` into one of them, for example with `INSERT ... SELECT`, `UPDATE` or `MERGE`, fails with `NOT_NULL_ASSERT_VIOLATION`. Previously, the read could report them as nullable and the write stored the `NULL`. A table that already holds such `NULL` values can return wrong results or fail the read: for example, a filter such as `IS NULL` on such a field can drop rows, and an `INT` or `BOOLEAN` field can read back as -1 or `false` instead of `NULL`. To restore the previous behavior, set `spark.sql.legacy.charVarcharIgnoreNestedNotNull` to `true`.
- Since Spark 4.4, `pyspark.pandas.merge_asof` (and the internal DataFrame as-of join under it) with `allow_exact_matches=False` and a `tolerance` keeps a right row that is exactly `tolerance` away from the left row, in every direction (backward, forward and nearest). Previously, such a row was dropped, because `allow_exact_matches=False` also made the tolerance bound exclusive. Now `allow_exact_matches` changes only the match itself, for every key type, which matches pandas `merge_asof` with integer and timestamp keys. For example, with `tolerance=2`, left key 5 and right key 3, a backward join now returns the right row.
- Since Spark 4.4, the DataFrame as-of join (the private `DataFrame._joinAsOf` in PySpark, with or without Spark Connect) returns one column per name in `on` when `on` is a column name or a list of names, placed first, as SQL `ASOF JOIN ... USING` does. For example, a join on `sym` returns `sym, ts, qty, ts, bid` instead of `ts, sym, qty, ts, sym, bid`, and `select("sym")` no longer fails with `AMBIGUOUS_REFERENCE`. Previously, the output kept the key column of both sides. The key keeps the type of the left side. Names are matched against the top-level column names, as in a regular `USING` join: a name that matches two columns uses the first one (it failed with `AMBIGUOUS_REFERENCE` before), and a nested (`s.x`), quoted or metadata column name now fails with `UNRESOLVED_USING_COLUMN_FOR_JOIN`. So does a name that is missing on either side, which failed with `UNRESOLVED_COLUMN` before. After the join, the inputs' metadata columns, such as a file source's `_metadata`, can no longer be selected, as after a regular `USING` join. A join with a Column for `on`, and `pyspark.pandas.merge_asof`, return the same columns as before. This applies to batch joins only: a join with a streaming side keeps the key column of both sides. To restore the previous output for batch joins, set `spark.sql.legacy.asOfJoin.keepBothUsingColumns` to `true`. A positional rename with `toDF` that lists both key columns now fails with `ASSIGNMENT_ARITY_MISMATCH`: set the config to `true` before you build the DataFrame, or list the columns of the new output. When a streaming query restarts from a checkpoint of an earlier version, a batch join used inside it, such as the static side of a stream-static join on a condition or a cross join, gets both key columns back where a deduplication of the query, such as `dropDuplicates()`, keeps them in its state, so the state of the query keeps its schema. The key columns reach the stateful step only up to the first step with its own column list, such as `select`, `withColumn`, `drop`, `withColumnRenamed`, `toDF`, `selectExpr` or a regular join on column names. A stream-stream join above the join can still store its rows with one key column. When two steps above the join, one above the other, each name a key of the right side through the right DataFrame, such as two filters on `quotes("sym")` where `quotes` is the right DataFrame, or one on `quotes("sym")` and one above it on `quotes("ex")`, the join still keeps one column for the key that the upper step names. When one batch join on column names in the query is under a union, `INTERSECT`, `EXCEPT` or CTE, no join in the query gets both key columns back. In these cases an existing query whose state holds the key columns of the join fails to restart with a state schema error such as `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To fix that for a checkpoint of an earlier version, set the config to `true` before you build the DataFrame, or use a new checkpoint location.
- Since Spark 4.4, `to_char` and `to_varchar` keep the ones digit when they format a zero value with a format string that has no digits after the decimal point. For example, `to_char(0, '999')` returns `'  0'` and `to_char(0, '999S')` returns `'  0+'`, where previously they returned `'   '` and `'+   '`. Formats that already rendered the zero, such as `'999.'` and `'099'`, are unchanged. Data derived from affected query results may need to be recomputed. To restore the previous behavior, set `spark.sql.legacy.toChar.formatZeroAsBlank` to `true`.
- Since Spark 4.4, a runtime bloom filter is built from a DSv2 scan only if reading the scan again returns the same rows, that is, if `DataSourceV2ScanRelation.isRepeatableRead` holds. When a rule outside Spark builds a `DataSourceV2ScanRelation` itself without setting `onlyRowWisePushdowns` or `repeatableRead`, Spark no longer builds a runtime bloom filter from that scan. Such a rule can set `onlyRowWisePushdowns` when every operation pushed into the scan works on each row by itself, or `repeatableRead` when a second read returns the same rows.
- Since Spark 4.4, `arrays_zip` accepts array-valued map lookups with computed, `NULL`, or non-string keys. Previously, it tried to use these keys as literal output field names and failed. For example, `SELECT to_json(arrays_zip(map(1, array(10))[1]))` now returns `[{"0":10}]`, where `0` is the first argument's field name. String literal keys also use positional names when collation adds a cast before field naming.
- Since Spark 4.4, `spark.sql.legacy.persistentCatalogFirst` defaults to `true`. A partially qualified 2-part reference such as `builtin.func()` or `session.func()` now tries the current catalog before the virtual `system` catalog, so a persistent `builtin` or `session` schema in the current catalog is reached when it contains an object of the same name. Previously the `system` catalog was tried first. Explicit `SET PATH` and `spark.sql.defaultPath` values are not affected, since they set the order directly. To restore the previous behavior, set `spark.sql.legacy.persistentCatalogFirst` to `false`.
- Since Spark 4.4, when `spark.sql.cbo.enabled` is `true`, the optimizer estimates plans over analyzed `CHAR` columns from their column statistics, as it does for `STRING` columns. Since Spark 3.4, read-side `CHAR` padding (`spark.sql.readSideCharPadding`, `true` by default) hid these statistics, so, for example, a filter on a `CHAR` partition column was estimated to keep every row. The estimate assumes evenly distributed values, so for a skewed partition it can now be smaller than the data, and the pruned relation can become small enough to be broadcast. This also applies to partition pruning when only `spark.sql.cbo.planStats.enabled` is `true`. The same applies to `CHAR` and `VARCHAR` columns when `spark.sql.charVarchar.standardSemantics.enabled` or `spark.sql.preserveCharVarcharTypeInfo` is `true`. In every mode, a `CHAR` or `VARCHAR` column explicitly cast to a `STRING` of the same collation also keeps its statistics, as does the cast that a comparison or union with a `STRING` adds under these confs. An equi-join between `CHAR` keys of different lengths keeps its previous estimate in every mode, and under these confs so does one between other `CHAR` or `VARCHAR` keys of different types, such as `VARCHAR(5)` and `VARCHAR(10)`.
- Since Spark 4.4, a side of a join that is unique on a `CHAR` or `VARCHAR` column, such as a `GROUP BY` of the column, is also taken as unique on the column cast to a `STRING` of the same collation, whether the cast is a join key or a projected column. The cast is explicit in a query, or added by a comparison with a `STRING` when `spark.sql.charVarchar.standardSemantics.enabled` or `spark.sql.preserveCharVarcharTypeInfo` is `true`. So the optimizer now removes, for example, a left outer join whose right side is such a side when only left-side columns are used. With `spark.sql.cbo.enabled` off (the default), or when CBO cannot estimate the join's row count, it also estimates the size of a join with such a side as the sum of the sides instead of their product, as it does for `STRING` columns, so the join can become small enough to be broadcast in a join above it. Query results are unchanged.
- Since Spark 4.4, Variant colon paths decode the same quoted-key escapes as `variant_get`, and their inferred column names use the decoded keys instead of the raw escaped text. Views and queries that depend on the old names may need explicit aliases or `spark.sql.legacy.variantPathBackslashAsLiteral=true`. Set this flag before creating the query: colon paths retain the setting used when they were parsed. A SQL script or a pipeline SQL file is parsed in full before its statements run, so a statement in it that sets this flag does not reach the colon paths in its own statements; set the flag before running the script, or in the pipeline configuration. A colon path whose last key is `['*']`, such as `v:a['*']`, `v:a['*'][0]` or `v:['*']`, now has the inferred column name `*`: `v:a['*']` and `v:a['*'][0]` were previously named `a`, and `v:['*']` had no inferred name. A bracket key that starts with whitespace, such as `v:[' key']`, now has the inferred column name ` key`, with the whitespace, where it was previously named `key`. Queries or views that depend on those old names need an explicit alias or `spark.sql.legacy.variantPathBackslashAsLiteral=true`.
- Since Spark 4.4, a predicate evaluated through generated code outside of whole-stage codegen, such as a filter condition with whole-stage codegen disabled or a join condition, and has several top-level conjuncts joined by `AND`, evaluates a subexpression common to its top-level conjuncts, whether several of them share it or one of them repeats it, just before the first conjunct that always evaluates it, instead of before the whole condition. So a `FALSE` conjunct before them stops the evaluation, as `AND` does when evaluated directly, and an error the subexpression raises on the row, such as `ARITHMETIC_OVERFLOW` in ANSI mode, is no longer raised. For example, `SELECT a FROM t WHERE b < 0 AND y + 1 > 0 AND y + 1 > -1` no longer fails on a row where `b` is `1` and `y` is `2147483647`. A conjunct that has the subexpression only in a part that may not run, such as one branch of `CASE WHEN` or `IF`, a later argument of `COALESCE` or `nanvl`, the right side of `AND` or `OR`, an element of the list of `IN`, the body of a lambda function or the argument of a `try_` function that catches its errors, such as `try_add` on dates or `try_divide` on intervals, no longer counts; a subexpression that every branch of a `CASE WHEN` or `IF` always evaluates still counts, as in `CASE WHEN id % 2 = 0 THEN g(s) + 1 ELSE g(s) + 2 END`, but not one that a branch evaluates only conditionally, as in `IF(id > 4, g(s), 0)`. For a conjunct that does not count, the subexpression is evaluated where it occurs, so it can be evaluated twice on a row, in the branch and again for a later conjunct. A filter with whole-stage codegen, the default, places such a subexpression in the same way, so since Spark 4.4 it can also evaluate one twice on a row, and it does so for a condition with a single top-level conjunct too. Outside of whole-stage codegen, such a condition, e.g. `a IS NULL OR y + 1 > 0 OR y + 1 < -1`, still evaluates its common subexpressions before the whole condition. A subexpression in a short-circuit that is not taken into account, such as `elt` or the dividend of `/`, `%` and `pmod`, which skip it when the divisor is `NULL`, is still evaluated before the conjunct that has it.
- Since Spark 4.4, `make_timestamp`, `make_timestamp_ltz` and `make_timestamp_ntz` return `NULL` for a seconds value above 2147.483647 or below -2147.483648, or raise `DATETIME_FIELD_OUT_OF_BOUNDS` when `spark.sql.ansi.enabled` is `true`, as they do for other out-of-range seconds such as 61; `try_make_timestamp`, `try_make_timestamp_ltz` and `try_make_timestamp_ntz` return `NULL`. Previously, such a value wrapped around modulo 2^32 microseconds and could return a wrong timestamp, for example `make_timestamp_ntz(2020, 1, 1, 0, 0, 4324.967296)` returned `2020-01-01 00:00:30`.
- Since Spark 4.4, `FROM STREAM(table) changes` interprets bare `changes` as an unbounded `CHANGES` clause, matching `FROM STREAM table changes`. Previously, the parenthesized form treated `changes` as an implicit table alias. To retain the alias, use `AS changes` or a backquoted alias such as `` `changes` ``.
- Since Spark 4.4, dividing an ANSI interval by a number raises `INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION` (SQLSTATE 22015) whenever the result does not fit the interval type, in every evaluation mode. Previously, dividing the minimum year-month or day-time interval by `-1` raised `ARITHMETIC_OVERFLOW` (SQLSTATE 22003) in generated code, and dividing an interval by a decimal or a floating-point number whose quotient, once rounded, does not fit the type, or is infinite, raised a `java.lang.ArithmeticException` without an error condition.
- Since Spark 4.4, when a file source reads a partition column with a user-specified `DECIMAL` type from directory names, it converts each value to the precision and scale of that type, rounding half up as `CAST` does. Previously, the vectorized Parquet and ORC readers applied the declared scale to the digits in the directory name without an error, for example `d=1.5` read as `DECIMAL(10,2)` returned `0.15`. Data derived from affected query results may need to be recomputed. A value that does not fit the declared precision now fails with `INVALID_PARTITION_VALUE` regardless of `spark.sql.ansi.enabled`. Previously, those readers returned a wrong value and the other readers returned `NULL`. To get `NULL` for such a value, set `spark.sql.sources.validatePartitionColumns` to `false`. Partitions tracked in the catalog are not affected.
- Since Spark 4.4, when a file source reads a partition column with a user-specified `TINYINT` or `SMALLINT` type from directory names, a value out of the range of that type fails with `INVALID_PARTITION_VALUE` regardless of `spark.sql.ansi.enabled`, as it does for `INT`. Previously, the value wrapped around without an error, for example `b=300` read as `TINYINT` returned `44`. Data derived from affected query results may need to be recomputed. To get `NULL` for such a value, set `spark.sql.sources.validatePartitionColumns` to `false`. Reading partitions tracked in the catalog is not affected, but writing to a table whose catalog tracks such a partition, for example one added by `MSCK REPAIR TABLE`, can now fail with `NumberFormatException` unless `spark.sql.sources.validatePartitionColumns` is `false`.
- Since Spark 4.4, a cast from `DECIMAL(19, 0)` to `BIGINT` is no longer treated as an up-cast because it can overflow. Previously, the optimizer could remove such a cast or unwrap it in a comparison, so a query returned a wrong result for a value out of the range of `BIGINT` instead of failing with `CAST_OVERFLOW`, or instead of using the wrapped-around value when `spark.sql.ansi.enabled` is `false`. For example, for a `DECIMAL(19, 0)` column `d` with the value `9999999999999999999`, `try_cast(d AS BIGINT) IS NOT NULL` returned `true` and `CAST(CAST(d AS BIGINT) AS DOUBLE)` returned `1.0E19`. Data derived from affected query results may need to be recomputed. Also, the checks that allow only up-casts now reject `DECIMAL(19, 0)` for `BIGINT` as they do for `DECIMAL(20, 0)`. For example, `Dataset.as[Long]` fails with `CANNOT_UP_CAST_DATATYPE` on a `DECIMAL(19, 0)` column, such as an Oracle `NUMBER(19)` column that the JDBC data source reads as `DECIMAL(19, 0)`, or the result of `sum` over a `DECIMAL(9, 0)` column. With Spark Connect, the Scala client instead fails when it reads the result, with `Reading 'LongType' values from a class org.apache.arrow.vector.DecimalVector instance is not supported.` The `STRICT` store assignment policy fails with `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`. To keep converting such values, cast them to `BIGINT` explicitly.
- Since Spark 4.4, `size` and `cardinality` of a map built by `map(...)` return the number of entries of the built map. Previously, the optimizer could return the number of key-value pairs instead, for example `size(map(1, 'a', 1, 'b'))` returned `2` instead of `1` when `spark.sql.mapKeyDedupPolicy` is `LAST_WIN`. Data derived from affected query results may need to be recomputed. Under the default `EXCEPTION` policy, such a query now fails with `DUPLICATED_MAP_KEY`, and a NULL key fails with `NULL_MAP_KEY`, as building the map does. This also applies to a map inside `array(...)`, for example `size(array(map(k, 1)))`.
- Since Spark 4.4, when `spark.sql.ansi.enabled` is `false`, `size` and `cardinality` of an array built by `array(...)` evaluate the LEGACY casts in it that can fail, such as a cast from an interval to `TINYINT`, from a string to an interval, or, when `spark.sql.preserveCharVarcharTypeInfo` or `spark.sql.charVarchar.standardSemantics.enabled` is `true`, to `VARCHAR(n)`. Previously, the optimizer could return the number of elements without evaluating such a cast. For example, for an `INTERVAL SECOND` column `i` with the value `INTERVAL '1000' SECOND`, `size(array(CAST(i AS TINYINT)))` returned `1` instead of failing with `CAST_OVERFLOW`, and `try_add(DATE'2020-01-01', size(array(CAST(i AS TINYINT))))` returned `2020-01-02` instead of `NULL`. Data derived from affected query results may need to be recomputed.
- Since Spark 4.4, Data Source V2 file scans correctly evaluate deterministic Python UDF filter predicates that reference only partition columns. Previously, these predicates could be dropped, returning rows that did not satisfy the filter (SPARK-60486). Data derived from affected query results may need to be recomputed.
- Since Spark 4.4, when a file source reads a partition column with a user-specified datetime type such as `DATE` or `TIMESTAMP` from directory names, a value that cannot be cast to that type fails with `INVALID_PARTITION_VALUE` regardless of `spark.sql.ansi.enabled`. Previously, such a value became `NULL` when `spark.sql.ansi.enabled` was `false`. When it was `true`, a `TIMESTAMP_NTZ` value with a valid date and an invalid time, such as `2020-01-01 25:00:00`, became the start of that day. To get `NULL` for such a value, set `spark.sql.sources.validatePartitionColumns` to `false`. Partitions tracked in the catalog are not affected.
- Since Spark 4.4, quoted Variant path keys decode `\\`, `\/`, `\b`, `\f`, `\n`, `\r`, `\t`, `\uXXXX` (including valid surrogate pairs), and escapes of the enclosing quote (`\'` or `\"`). Previously, backslashes were literal, so existing paths can match different keys or become invalid. For example, use `$['a\\']` instead of `$['a\']`. Unknown escapes and unpaired surrogate escapes stay literal. Dot-notation keys are unchanged. To keep the old behavior, set `spark.sql.legacy.variantPathBackslashAsLiteral` to `true` before creating the query.
- Since Spark 4.4, `variant_get` and `try_variant_get` with an explicitly collated target type, such as `'STRING COLLATE UTF8_LCASE'`, compare and combine their result using that collation, as a column of that type does. Previously the target collation was ignored, so `variant_get(v, '$.a', 'STRING COLLATE UTF8_LCASE') = 'abc'` was case-sensitive. Combining such a result with a string of a different implicit collation, such as a `STRING` column, now fails with `INDETERMINATE_COLLATION_IN_EXPRESSION` in a comparison or `IN`, and in `||`, `COALESCE` or `CASE` gives a result with indeterminate collation that fails when it is compared or stored, for example by `CREATE TABLE AS SELECT`; use a `COLLATE` clause to choose the collation. In a view or table with a `DEFAULT COLLATION`, a result with an explicit `'STRING COLLATE UTF8_BINARY'` target now uses UTF8_BINARY; previously it used the default collation. A stream-stream join on such a result with a non-binary collation, such as UTF8_LCASE, now fails with `STATE_STORE_UNSUPPORTED_OPERATION_BINARY_INEQUALITY`.
- Since Spark 4.4, the SQL config `spark.sql.xml.variant.respectInferSchema` is deprecated. Use the XML data source option `variantPrimitivesAsString` instead. When the option is set, it alone decides whether values read into a `VARIANT` are kept as strings, regardless of `inferSchema` and the config. When it is not set, the config keeps its previous behavior: with the default `true`, values are kept as strings if `inferSchema` is `false`.
- Since Spark 4.4, a write to a Data Source V2 table that parses the SQL text of a generation expression binds an unqualified built-in function name to `system.builtin`, regardless of the SQL path and `spark.sql.functionResolution.sessionOrder`. Previously, a temporary function or a function in the SQL path with the same name could shadow the built-in function, so that the write could silently store a value of an auto-filled generated column that does not match the generation expression, and it checked a provided value against that function (SPARK-60866). Rows that are already stored keep their values, and data derived from them may need to be recomputed.
- Since Spark 4.4, `CREATE TABLE` and `REPLACE TABLE` on a Data Source V2 table fail with `UNSUPPORTED_EXPRESSION_GENERATED_COLUMN` when a generation expression calls a Data Source V2 scalar function that has a magic `invoke` method. Previously, they accepted such a call, and a write could resolve the function name in its own session, so that it stored another value or failed (SPARK-60866). To run these statements, change the expression to call only built-in functions. Existing generated columns that call such a function are not rejected.
- Since Spark 4.4, an auto-filled generated column of a Data Source V2 table reads a column referenced in a lambda function, such as `i` in `transform(a, x -> x + i)`, or with `IDENTIFIER`, such as `IDENTIFIER('i')`, from the value stored in that column. Previously, it read the value of the query before the store assignment cast, so it could silently store a value that does not match the stored column, and a later write of that row failed with `CHECK_CONSTRAINT_VIOLATION` (SPARK-60817). Rows that are already stored keep their values, and data derived from them may need to be recomputed.
- Since Spark 4.4, an auto-filled generated column of a Data Source V2 table reads a field of another column, such as `s.f`, from the value stored in that column. Previously, it read the value of the query before the store assignment cast, so it could silently store a value that does not match the stored column, and a later write of that row failed with `CHECK_CONSTRAINT_VIOLATION` (SPARK-60803). Rows that are already stored keep their values, and data derived from them may need to be recomputed.
- Since Spark 4.4, `spark.addArtifact` and `spark.addArtifacts` take a file whose name ends with `.sparkpkg` as a [native data source package](sql-native-data-sources.html), also when it is added with `file=True`, `pyfile=True` or `archive=True` in Python without Spark Connect, or with `file=True` from a Spark Connect client, and fail with `INVALID_NATIVE_DATA_SOURCE_PACKAGE` for such a file that is not a valid package, or whose version Spark does not support, or that has no library for the platform of the driver. Previously, it was added as a file, a Python file or an archive, or ignored without a flag in Python without Spark Connect. To add such a file as before, rename it. To add it as a file of the session without the check, set the static configuration `spark.sql.dataSource.native.enabled` to `false`, which disables native data sources; in Python, it is then still not added as a Python file or an archive.
- Since Spark 4.4, `vector_avg` avoids intermediate subtraction overflow when updating running averages for `ARRAY<FLOAT>` inputs. Extreme finite inputs that previously produced infinity or `NaN` during updates may now produce a finite average. An infinite running average combined with a finite value or an infinity of the same sign now produces infinity with that sign instead of `NaN`. Opposite infinities and `NaN` inputs continue to produce `NaN`.
- Since Spark 4.4, `spark.sql.execution.arrow.pythonUDF.columnarInput.enabled` is `false` by default: Arrow-based Python UDFs read rows from an Arrow-backed upstream operator, such as a Data Source V2 scan or the Arrow cache, as before Spark 4.2. With columnar input, they kept the columns that they pass through until the results of their batch came back from Python, and failed or returned wrong results when the operator reused or released the vectors of the batch in the meantime. To enable columnar input again, set `spark.sql.execution.arrow.pythonUDF.columnarInput.enabled` to `true`. They then copy the columns that they pass through as rows, so that the results are correct for every operator.
- Since Spark 4.4, the conversion of columnar batches to rows releases each batch with `ColumnVector.closeIfFreeable` once its rows are consumed also when it is not whole-stage code-generated, e.g. when the query has more than `spark.sql.codegen.maxFields` fields or `spark.sql.codegen.wholeStage` is `false`, as the generated code has done since Spark 3.5.4 and 4.0. A `ColumnVector` that a Data Source V2 source reuses across batches, such as an `ArrowColumnVector` over a `VectorSchemaRoot` that is refilled for every batch, must override `closeIfFreeable` to do nothing.
- Since Spark 4.4, `spark.sql.charVarchar.standardSemantics.enabled` (default `false`) is a preview feature that may change in future releases. When true, it enables first-class `CHAR(n)` and `VARCHAR(n)` semantics throughout schemas and query plans: `CHAR` -> `VARCHAR` -> `STRING` form a type-precedence family, explicit casts can return constrained types, least-common-type resolution for `COALESCE`/`CASE`/`UNION` can return `CHAR` or `VARCHAR`, and string expressions that transform their input return `STRING`. Assignment and reads enforce the declared length, padding `CHAR` to `n` characters and raising `EXCEED_LIMIT_LENGTH` when non-space content does not fit. Comparing a CHAR column with a string literal no longer pads the literal, so `WHERE char_col = 'ab'` does not match a stored `'ab  '`. The default remains the Spark 3.1 table-schema overlay on `STRING`. This opt-in mode is preferred over the experimental `spark.sql.preserveCharVarcharTypeInfo`, which instead keeps constrained types through transforming expressions. See [Character String Types](sql-ref-character-string-types.html) for the preview semantics; the entries below note area-specific behavior that changed. Later CHAR/VARCHAR bullets that do not name `preserveCharVarcharTypeInfo` apply when the preview flag is true, except `from_avro` value assignment, which also runs when only `preserveCharVarcharTypeInfo` is true.
- Since Spark 4.4, when `spark.sql.charVarchar.standardSemantics.enabled` is true, `from_json` length-checks JSON object names used as `MAP<CHAR(n), _>` or `MAP<VARCHAR(n), _>` keys without padding or trimming them. A `CHAR(n)` key must already be exactly `n` characters, and a `VARCHAR(n)` key must already be at most `n` characters; duplicate names are kept, exactly as for STRING keys, and `spark.sql.mapKeyDedupPolicy` is not applied. A key that fails the check makes the enclosing map a bad record: in `PERMISSIVE` mode the nearest enclosing struct field becomes `null` (its sibling fields are preserved), and if the map is inside an array or another map, that whole array or map becomes `null`; in `FAILFAST` mode parsing fails with `UNSUPPORTED_JSON_CHAR_VARCHAR_MAP_KEY` (SQLSTATE `0A000`) as the cause of `MALFORMED_RECORD_IN_PARSING`. The same parser-level check runs for any JSON scan whose reader schema carries a CHAR/VARCHAR map key, including catalog JSON tables, since under standard semantics those keys stay CHAR/VARCHAR all the way to the scan: an off-width key becomes a bad record there too, rather than being padded or raising `EXCEED_LIMIT_LENGTH`. Unlike `from_json`, keys that pass the check are then rebuilt read-side, so on the scan path `spark.sql.mapKeyDedupPolicy` does apply and a duplicate name can raise `DUPLICATED_MAP_KEY`. JSON file scans, including scans inside persisted views, read the flag from the executing session. The optimizer no longer folds `from_json(to_json(m))` to `m` when that schema has a CHAR/VARCHAR map key, so the length check still runs on the round trip.
- Since Spark 4.4, `schema_of_json`, `schema_of_csv`, and `schema_of_xml` accept CHAR/VARCHAR document arguments when CHAR/VARCHAR are first-class. In Spark 4.3, with `spark.sql.preserveCharVarcharTypeInfo` on, they rejected those arguments because the child type was not STRING.
- Since Spark 4.4, when `spark.sql.preserveCharVarcharTypeInfo` is true and `spark.sql.charVarchar.standardSemantics.enabled` is false, ORC reads that apply a CHAR/VARCHAR schema over STRING storage return the stored values without ORC truncation, matching Parquet. Previously the ORC reader requested `char(n)`/`varchar(n)` and truncated STRING-stored values to `n`. Read-side length checks (`EXCEED_LIMIT_LENGTH`) apply only when `spark.sql.charVarchar.standardSemantics.enabled` is true.
- Since Spark 4.4, when `spark.sql.charVarchar.standardSemantics.enabled` is true, XML names used as `MAP<CHAR(n), _>` or `MAP<VARCHAR(n), _>` keys in `from_xml` and the XML datasource are length-checked without padding or trimming. The checked names are element names, `attributePrefix` plus attribute names (default prefix `_`), and the `valueTag` (default `_VALUE`) when mixed text is present. A `CHAR(n)` key must already be exactly `n` characters, and a `VARCHAR(n)` key must already be at most `n` characters. Mismatched keys fail with `UNSUPPORTED_XML_CHAR_VARCHAR_MAP_KEY` (SQLSTATE `0A000`) and follow the XML parse mode (`PERMISSIVE` or `FAILFAST`). Exact repeated names last-win; `spark.sql.mapKeyDedupPolicy` is not applied. XML CHAR/VARCHAR values use the same pad and `EXCEED_LIMIT_LENGTH` checks as other parsed text. Empty, attribute-only, and text-only map elements stay SQL NULL or a malformed record; they do not become an empty map or a `valueTag` entry. In Spark 4.3, `from_xml` and XML reader schemas rejected CHAR/VARCHAR with `UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING`, or replaced them with STRING when `spark.sql.legacy.charVarcharAsString` was true, so CHAR/VARCHAR map keys did not reach the parser. When the standard-semantics flag is false and `spark.sql.preserveCharVarcharTypeInfo` is true, short CHAR keys are padded and over-length CHAR or VARCHAR keys raise `EXCEED_LIMIT_LENGTH`.
- Since Spark 4.4, when CHAR/VARCHAR are first-class (`spark.sql.charVarchar.standardSemantics.enabled` or `spark.sql.preserveCharVarcharTypeInfo`), `from_avro` assigns CHAR/VARCHAR on STRING values (pad, then trim-and-`EXCEED_LIMIT_LENGTH`; Avro ENUM symbols are not assigned). Avro map keys of CHAR/VARCHAR are length-checked without padding or trimming only when the preview flag is true, in `from_avro` and Avro file scans, matching JSON/XML object names; an off-width key fails with `UNSUPPORTED_AVRO_CHAR_VARCHAR_MAP_KEY` (SQLSTATE `0A000`). `from_avro` PERMISSIVE returns a struct with every field NULL (NULL for a non-struct schema); file scans do not wrap per-row PERMISSIVE around the error. `to_avro` does not pad or trim. Avro file scans still leave CHAR padding of STRING values to read-side CHAR padding rather than the deserializer.
- Since Spark 4.4, Hive `TRANSFORM` / `MAP` / `REDUCE` with CHAR/VARCHAR `AS` types keeps script I/O as unbounded STRING and applies Spark assignment (CHAR padding and `EXCEED_LIMIT_LENGTH` on overflow) in a `Project` when `spark.sql.charVarchar.standardSemantics.enabled` or `spark.sql.preserveCharVarcharTypeInfo` is true. Previously, with only `spark.sql.preserveCharVarcharTypeInfo` set, scalar CHAR/VARCHAR output without a SerDe failed with an unsupported-type error, nested CHAR/VARCHAR output without a SerDe kept the declared type with no padding or length check, and Hive SerDe deserialized `char(n)`/`varchar(n)` with Hive truncation. When both configs are false, `AS (c CHAR(n))` remains STRING with no pad and no length check.
- Since Spark 4.4, the options maps passed to `from_csv`, `to_csv`, `schema_of_csv`, `from_json`, `to_json`, `schema_of_json`, `from_xml`, `to_xml`, and `schema_of_xml` must be foldable after replacing `RuntimeReplaceable` expressions. Previously, Spark evaluated non-foldable options during analysis, which allowed some constant expressions but could fail with an internal error or incorrectly evaluate row-dependent expressions. To allow deterministic and row-independent non-foldable options, set `spark.sql.legacy.allowNonFoldableOptions` to `true`. Row-dependent, unevaluable, and nondeterministic options are always rejected.
- Since Spark 4.4, when an already-analyzed Data Source V2 query is refreshed after a compatible schema change, connectors can return more data columns from the current table schema in `Scan.readSchema()` than requested by `SupportsPushDownRequiredColumns.pruneColumns`. Previously, this partial pruning could fail planning because the scan reported columns absent from the analyzed relation output.
- Since Spark 4.4, when an already-analyzed Data Source V2 query is refreshed, if rebinding an expanded struct used as a map key causes distinct current keys to collide under the analyzed schema, the query fails with `DUPLICATED_MAP_KEY` by default instead of returning duplicate keys. With `spark.sql.mapKeyDedupPolicy=LAST_WIN`, the last value is kept.
- Since Spark 4.4, the Oracle JDBC datasource maps bare `NUMBER` columns (declared without explicit precision or scale) to `DecimalType(38, 18)` instead of `DecimalType(38, 10)`. This uses `DecimalType.DEFAULT_SCALE` and preserves up to 18 fractional digits instead of 10, reducing silent precision loss. However, the integer range shrinks from 28 to 20 digits; bare `NUMBER` values with more than 20 integer digits that previously read correctly will raise `NUMERIC_VALUE_OUT_OF_RANGE`. The same change applies to Oracle `FLOAT` columns, which JDBC reports as `NUMERIC` with `scale = -127`. Columns with explicit `NUMBER(p,s)` are not affected. To restore the previous `DecimalType(38, 10)` mapping, set `spark.sql.legacy.oracle.numberMapping.enabled` to `true`.
- Since Spark 4.4, when `spark.sql.charVarchar.standardSemantics.enabled` is false and `spark.sql.readSideCharPadding` is true (the default), JDBC Data Source V2 catalog tables on H2, PostgreSQL, SQL Server, and Oracle push CHAR equality, inequality, null-safe equality, and `IN`/`NOT IN`. In 4.3 the default read-side padding wrap kept those filters in Spark. Pushed predicates use the remote collation, so a case-insensitive SQL Server collation can match a stored `'ABC'` with `flag = 'abc'` while a Spark-local comparison would not. The V1 path (`spark.read.jdbc` and `USING jdbc`) still evaluates these CHAR filters in Spark. PostgreSQL's internal `"char"` type (JDBC type name `char`) is mapped to `STRING` instead of `CHAR(1)`, so Spark no longer blank-pads its empty value.
- Since Spark 4.4, when `spark.sql.charVarchar.standardSemantics.enabled` is false and `spark.sql.readSideCharPadding` is true (the default), `IS [NOT] NULL` over a CHAR scan column is unwrapped to the raw column for every Data Source V2 source, including every JDBC dialect. Previously the padding wrap kept that null check in Spark.
- Since Spark 4.4, when `spark.sql.charVarchar.standardSemantics.enabled` is false and `spark.sql.readSideCharPadding` is true (the default), an overwrite of a Data Source V2 table by a condition on a CHAR column, such as `INSERT INTO t REPLACE WHERE dep = 'hr'`, `INSERT OVERWRITE t PARTITION (dep = 'hr')` or `DataFrameWriterV2.overwrite`, compares the column values padded as a read returns them. For a `CHAR(8)` column `dep`, the data source receives `CHAR_READ_SIDE_PADDING(dep, 8, ' ') = 'hr      '`. Previously it received `dep = 'hr      '`, which compared the stored values with the padded literal and silently kept the rows whose values were stored without padding, so a table written by such an overwrite may still contain rows that it should have replaced. A data source that implements `SupportsOverwrite` with V1 filters receives `dep IN ('hr', 'hr ', ..., 'hr      ')` instead, which also matches the values stored without padding, unless the column has a collation other than `UTF8_BINARY` or the `IN` would need more than 256 values. A data source that does not accept the condition it receives now fails such an overwrite with `_LEGACY_ERROR_TEMP_2245`, also when the values are stored with padding. A condition that uses a CHAR column in another way, such as `dep >= 'h'`, `dep LIKE 'h%'` or `rtrim(dep) = 'hr'`, now fails with `_LEGACY_ERROR_TEMP_1109` on every data source. `IS [NOT] NULL` on a CHAR column is not affected. To restore the previous behavior, set `spark.sql.legacy.noCharPaddingInOverwriteCondition` to `true`.
- Since Spark 4.4, a CHAR/VARCHAR column of the outer query that a LATERAL or correlated subquery returns keeps its CHAR/VARCHAR type, as an inner column does. Previously it became `STRING`: comparisons against it were not padded and could silently return no rows, and CTAS and views over it stored `STRING`. Inside a LATERAL subquery this affected `t.c AS k`, `t.c` and `t.*` in all earlier versions; in other correlated subqueries it affected `t.c AS k` in all earlier versions, `t.*` since Spark 4.2 and `t.c` since Spark 4.3. A table created with CTAS over such a column now gets `CHAR(n)`/`VARCHAR(n)`, so later inserts are length-checked (`EXCEED_LIMIT_LENGTH`) and CHAR values are padded. To keep `STRING`, cast the column in the query, for example `CAST(t.c AS STRING) AS k`. Permanent views created by an earlier version keep the `STRING` type they stored, so a view column that came from an outer CHAR column is still compared without CHAR padding, and a comparison such as `k = 'ab'` can return no rows until the view is recreated with `CREATE OR REPLACE VIEW` or `ALTER VIEW ... AS`. Views created `WITH SCHEMA EVOLUTION` are the exception: they take the CHAR/VARCHAR type from their query on the first read after the upgrade, although `DESCRIBE` still shows the stored `STRING`.
- Since Spark 4.4, the optimizer rule `SimplifyCaseConversionExpressions` no longer simplifies mixed case conversions `LOWER(UPPER(str))` to `LOWER(str)` or `UPPER(LOWER(str))` to `UPPER(str)`. This preserves standard Unicode case mapping semantics for non-ASCII characters such as Latin small letter dotless i (`ı` U+0131) and micro sign (`µ` U+00B5).
- Since Spark 4.4, the Oracle JDBC datasource maps Oracle DATE and TIMESTAMP to TimestampNTZType by default, ignoring the JDBC read option `preferTimestampNTZ` (DATE only when the driver default `oracle.jdbc.mapDateToTimestamp=true` surfaces it as TIMESTAMP; otherwise DATE stays DateType). In 4.3 and earlier these were read as TimestampType, or as TimestampNTZType only when `preferTimestampNTZ=true`. This faithfully represents these zoneless Oracle types. Unaffected: Oracle DATE read with `oracle.jdbc.mapDateToTimestamp=false` (mapped to DateType, as before), and TIMESTAMP WITH TIME ZONE / TIMESTAMP WITH LOCAL TIME ZONE. Symmetrically, a TimestampNTZType column written to Oracle is now bound zoneless via `setObject` rather than a JVM-default-zone `java.sql.Timestamp`, so the stored value may differ depending on the JVM default time zone. To restore the previous read and write behavior, set `spark.sql.legacy.oracle.timestampNTZMapping.enabled` to `true`. The JDBC options `zonelessTimestampAsNTZ` (type mapping) and `timestampNTZAsWallClock` (read and write conversion) control the two behaviors separately per read or write, and take precedence over this configuration. For tables in a JDBC catalog, set `zonelessTimestampAsNTZ` as a catalog option instead, as there per-query values do not apply. For tables created with `CREATE TABLE ... USING jdbc`, set these options in the table's `OPTIONS`; per-query values may not apply, since the table's resolved relation is cached.
- Since Spark 4.4, a nondeterministic common expression that a conditional branch reads more than once is evaluated once, and every read sees that one value. `BETWEEN` and `NULLIF` read their input twice, so an expression such as `CASE WHEN c THEN monotonically_increasing_id() BETWEEN 3 AND 5 END` previously gave each read its own value and could return a different result. Queries whose results depended on the earlier behaviour change, and an optimized or physical plan may now show a `with` node for such a branch. A definition that is cheap to evaluate and reports itself deterministic is still substituted at every read, as before.
- Since Spark 4.4, `CREATE FUNCTION` for a persistent SQL function fails with `INVALID_TEMP_OBJ_REFERENCE` when the function body reads a session variable through an `IDENTIFIER` clause, matching the existing rejection of a direct variable reference. Such a function previously succeeded at creation and failed when called from a session where the variable did not exist. To restore the previous behavior, set `spark.sql.legacy.allowSessionVariableInPersistedView` to `true`.
- Since Spark 4.4, `format_string` and `printf` pass a decimal argument to `java.util.Formatter` as a `java.math.BigDecimal`, so the floating-point conversions `%f`, `%e`, and `%g` format decimals instead of failing with `IllegalFormatConversionException`. `%a` still rejects a decimal, because `Formatter` supports it only for `float` and `double`. As a side effect, `%h` on a decimal now hashes the `java.math.BigDecimal` (unscaled value and scale) rather than Spark's internal `Decimal` (which hashes consistently with `Double`), so it can print a different hash than earlier releases; the two coincide for some values, such as zero at scale zero. `%s` output and `NULL` handling are unchanged.
- Since Spark 4.4, a Hive table that is read through its Hive SerDe, e.g. `STORED AS TEXTFILE` or Parquet with `spark.sql.hive.convertMetastoreParquet` set to `false`, returns `NULL` for the partition column of the default partition `__HIVE_DEFAULT_PARTITION__`. This matches data source tables and the Hive Parquet and ORC tables that Spark converts by default. Previously, a string partition column returned the name itself, so that a predicate on rows such as `a = 1 OR p IS NULL` skipped the partition, and a non-string partition column failed with `CAST_INVALID_INPUT` under ANSI mode. To select the default partition, use `p IS NULL` instead of comparing the column with the name.
- Since Spark 4.4, for storage-partitioned joins, `spark.sql.requireAllClusterKeysForCoPartition` requires every join key to be covered by some partition key instead of matching the partition keys positionally. As a result, a join-key column partitioned by more than one transform no longer prevents shuffle elimination, and `spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys.enabled` no longer additionally requires `spark.sql.requireAllClusterKeysForCoPartition` to be `false` when the join keys are a subset of the partition keys. As before, when the partition keys cover only part of the join keys, eliminating the shuffle still requires `spark.sql.requireAllClusterKeysForCoPartition` to be `false`. If `spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled` is set, it decides this instead, see the next entry.
- Since Spark 4.4, the one-side shuffle that `spark.sql.sources.v2.bucketing.shuffle.enabled` turns on follows the new `spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled`, as the storage-partitioned join does. It defaults to `spark.sql.requireAllClusterKeysForCoPartition`, which is `true`. A join runs on one side's partition keys only if they cover every join key. Previously, a join could run on partition keys that covered only some of the join keys. Now it runs on the layout of a side that covers every join key, or both sides are shuffled on all the join keys. So the number of partitions can change too. A cogroup changes the same way. To let such a join run on those partition keys again, set `spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled` to `false`. That also lifts the requirement for the storage-partitioned join, but keeps it for hash partitionings.
- Since Spark 4.4, the CSV `extension` option must be non-empty and contain only letters. In Spark 4.3 and earlier, due to a bug in the extension validation check, empty strings and three-character suffixes containing non-letters (for example `ab1`) were accepted. This affects both writes and reads of CSV tables whose persisted `OPTIONS` contain such values; update the option to a non-empty letters-only suffix to restore access.
- Since Spark 4.4, when `array_repeat` or `array_insert` is asked to build an array larger than the maximum supported array length, generated code raises the same error as interpreted evaluation. `array_repeat` now fails with `COLLECTION_SIZE_LIMIT_EXCEEDED.PARAMETER` instead of the internal error `_LEGACY_ERROR_TEMP_2176`, and `array_insert` fails with `COLLECTION_SIZE_LIMIT_EXCEEDED.FUNCTION` instead of `COLLECTION_SIZE_LIMIT_EXCEEDED.PARAMETER`, which named a `count` parameter that `array_insert` does not have. Both functions raise an error under exactly the same conditions as before; only the reported error condition changes.
- Since Spark 4.4, `/*+ ... */` inside a bracketed comment is parsed as a nested comment, so its closing `*/` no longer closes the outer comment. For example, `/* note /*+ x */ SELECT 1` previously returned `1`, but now raises `UNCLOSED_BRACKETED_COMMENT`. Close the outer comment explicitly, for example `/* note /*+ x */ */ SELECT 1`.
- Since Spark 4.4, `spark.sql.sources.v2.bucketing.partition.filter.enabled` defaults to `true`. In a storage-partitioned join, the partition key groups pushed down to both sides may now be narrowed to those that can produce output for the join type, instead of always taking the union of the two sides' groups: an inner or semi join may keep only the groups present on both sides, a join that keeps or tests every left row (left outer, left anti, left single, existence) keeps the left side's groups, a right outer join keeps the right side's, and a full outer join is unaffected; a CROSS join carrying an equality condition is treated like an inner join. The narrowing is skipped when either side's partitioning may contain unknown partition keys, as after a shuffle on one side, so such a join keeps the full union. A group that is dropped is not scanned at all, so a query may read fewer files. To restore the previous behavior, set `spark.sql.sources.v2.bucketing.partition.filter.enabled` to `false`.
- Since Spark 4.4, `spark.sql.sources.v2.bucketing.partitionKeyOrdering.enabled` defaults to `true`. A V2 scan that reports a keyed partitioning and no ordering that Spark keeps for the scan output now also reports itself sorted by its partition key expressions, because every row of such a partition evaluates them to the same value. That includes a scan that reports an empty ordering, or one that starts with a sort order on a column pruned from the scan output or on a partition transform and has no later sort order on a partition key other than a transform. It relies on each partition of the source holding a single partition key value, as `KeyGroupedPartitioning` requires. Partition transforms such as `days(ts)` or `bucket(8, id)` are left out of that ordering. This lets Spark drop a `Sort` it would otherwise place above the scan. An aggregate that groups by a leading run of the other key expressions, in key order, may also be planned as a sort aggregate rather than a hash aggregate. This is because `spark.sql.execution.replaceHashWithSortAgg` keys off the reported ordering. To restore the previous behavior, set `spark.sql.sources.v2.bucketing.partitionKeyOrdering.enabled` to `false`.
- Since Spark 4.4, `spark.sql.sources.v2.bucketing.preserveKeyOrderingOnCoalesce.enabled` defaults to `true`. When `GroupPartitionsExec` merges several input partitions that share one partition key value into a single output partition, it now keeps sort orders over the partition key expressions in the ordering it reports, since those expressions are constant within the merged partition. Sort orders over partition transforms such as `days(ts)` or `bucket(8, id)` are left out. Orders over other columns are still dropped, as the concatenation invalidates them, and a join that reduced the partition keys onto a common key space (see `spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled`) reports no order, since the merged partitions then share only the reduced key. This can remove a `Sort` downstream of the merge. To restore the previous behavior, set `spark.sql.sources.v2.bucketing.preserveKeyOrderingOnCoalesce.enabled` to `false`.
- Since Spark 4.4, when the `from_protobuf` option `unwrap.primitive.wrapper.types` is enabled, `from_protobuf` unwraps a present Protobuf primitive wrapper (such as `google.protobuf.Int32Value` or `StringValue`) whose inner `value` is unset or set to its default to the type's default value (`0`, `false`, `""`, or empty binary), regardless of the `emit.default.values` option. Previously such a wrapper unwrapped to `NULL` unless the `emit.default.values` option was enabled, which could also place a `NULL` into a non-nullable array element or map value. An absent wrapper field still unwraps to `NULL`.
- Since Spark 4.4, the value columns of `UNPIVOT` and `Dataset.unpivot` merge the nested nullability (array element, map value, and struct field nullability) of all unpivoted values. Previously, a value column took the nested nullability of the first listed value, so a `NULL` array element, map value, or struct field of a later value could be returned as a non-`NULL` value such as `0`, and `IS NULL` on it returned `false`. A view created by an earlier Spark version over such an `UNPIVOT` may have recorded the non-nullable nested type in its schema and can fail to read; recreate it with `CREATE OR REPLACE VIEW`. To restore the previous behavior, set `spark.sql.legacy.unpivot.useFirstValueNestedNullability` to `true`.
- Since Spark 4.4, when `spark.sql.parquet.fieldId.read.enabled` is true, a Parquet read fails with `PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE` if two or more requested fields of a struct (or of the top-level schema) resolve to the same Parquet field. This happens when one requested field is matched by field ID and another by name, or when two requested fields have the same field ID. In Spark 4.3 and earlier, such a read returned wrong values without an error: with the vectorized reader one of the fields read as non-null default values (for example `0`) or uninitialized data, and with the parquet-mr reader (`spark.sql.parquet.enableVectorizedReader` set to `false`) one of the fields read as `null`. To read the Parquet field more than once, request it once and refer to the resulting column more than once in the query.
- Since Spark 4.4, when `spark.sql.groupByOrdinal` is true (the default), the pipe `AGGREGATE` operator rejects an aliased integer literal in its `GROUP BY` clause, such as `TABLE t |> AGGREGATE sum(x) AS s GROUP BY 2 AS grp`, with `UNSUPPORTED_FEATURE.PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE`, because a bare integer literal in the same position is an ordinal. Previously the aliased literal was grouped as a constant. Bare ordinals and aliases on other grouping expressions are not affected. To restore the previous behavior, set `spark.sql.legacy.allowAliasedPipeAggregateOrdinals` to `true`.
- Since Spark 4.4, with whole-stage codegen enabled, a filter condition, including the `FILTER` clause of an aggregate function, evaluates the remaining top-level conjuncts of the condition on a row after one of them evaluates to `NULL`, as the SQL standard requires, and does so in the order they appear in the condition, as Spark already did with whole-stage codegen disabled. Only a `FALSE` conjunct stops the evaluation. One exception: an `IS NOT NULL` check on a column, or on an expression over it, that a later conjunct references is still evaluated before that conjunct and the conjuncts up to the check's own position, even when it is written after them, and can drop the row before an error one of them raises. Once a condition has a conjunct that can be `NULL`, the `IS NOT NULL` checks after that conjunct are evaluated in the order of the condition on every row, not only on rows where a conjunct is `NULL`. A row whose condition is `NULL` is still dropped, but an error raised by a later conjunct on that row, such as `ARITHMETIC_OVERFLOW` in ANSI mode, now fails the query. For example, `SELECT a FROM t WHERE NOT (a > 0 AND b > 0) AND y + 1 > 0` can fail with `ARITHMETIC_OVERFLOW` on a row where `a` is `NULL`, `b` is `1`, and `y` is `2147483647`, unless the row is dropped earlier by a `FALSE` conjunct or `IS NOT NULL` check that precedes `y + 1 > 0` in the condition, or skipped before the filter, for example by data source filter pushdown such as Parquet row group statistics. Previously the query skipped such a row with whole-stage codegen enabled. The later conjuncts also run on more rows than before, so a nondeterministic conjunct such as `rand(seed)` can return different values on the remaining rows, and a side-effecting user-defined function is called on rows that are dropped. To restore the previous behavior, set `spark.sql.legacy.filterShortCircuitOnNullConjunct` to `true`.
- Since Spark 4.4, an equality between the two sides of a join that can fail, such as, in ANSI mode, a cast of a string to a number, is no longer a join key when the join condition has a non-deterministic or throwable conjunct, such as a `CASE WHEN` with `raise_error`, written before it, because a join computes its keys on every row, ahead of the rest of its condition. The join evaluates such an equality in its condition after the conjuncts written before it, so a join that has no other key is planned as a nested loop join, and dynamic partition pruning does not use the equality. For example, with ANSI mode on, `SELECT * FROM l JOIN r ON CASE WHEN l.x > 3 THEN false WHEN l.x >= 0 THEN true ELSE raise_error('neg') END AND CAST(l.s AS INT) = r.z` no longer fails with `CAST_INVALID_INPUT` on a row of `l` whose `x` is `5` and whose `s` is `'abc'`. A stream-stream join with such a condition no longer has the equality in the key of its state, so a query started with Spark 4.3 or earlier cannot restart from its checkpoint, and such a join with no other key fails to start.
- Since Spark 4.4, the optimizer no longer infers a filter from data constraints when evaluating the filter can fail, such as, in ANSI mode, integral or decimal arithmetic, a division or a narrowing cast, or when it calls a user-defined function. The check is conservative, so a few filters that cannot fail are not inferred either, such as `upper(s) = 'A'`. For example, with ANSI mode on, `SELECT * FROM t WHERE x = y AND 10 / y > 0` no longer adds the filter `10 / x > 0`, which failed with `DIVIDE_BY_ZERO` on a row where `x` is `0` and `y` is `6`, although the query itself never divides by `x`. As a result, such a query no longer fails, a user-defined function is no longer evaluated twice per row, and such a filter no longer reaches the other side of a join, a data source, or partition pruning, so the query can read more data. Filters on plain comparisons, `IN`, `BETWEEN`, widening numeric casts, integral remainders by a non-zero constant such as `x % 2 = 0`, constants, subqueries whose correlation condition cannot fail, and many other expressions that cannot fail, such as `LIKE 'a%'`, `year(d) = 2024`, numeric arithmetic with ANSI mode off, and `+`, `-` and `*` over `FLOAT` and `DOUBLE` in any mode, are still inferred. To restore the previous behavior, set `spark.sql.legacy.inferFailableFiltersFromConstraints` to `true`.
- Since Spark 4.4, when a format is specified, `to_timestamp`, `try_to_timestamp`, and `to_timestamp_ltz` cast a numeric first argument to a string and parse it with the format, for example `to_timestamp(20201231, 'yyyyMMdd')` returns `2020-12-31 00:00:00`. This matches the existing behavior when `spark.sql.timestampType` is `TIMESTAMP_NTZ`. Previously, with the default `TIMESTAMP_LTZ` timestamp type, such calls failed with `INTERNAL_ERROR`. Note that the string form of the number is parsed, so a DECIMAL `1.5` is parsed as `"1.5"`.
- Since Spark 4.4, the Spark Thrift Server logs a warning at startup when `hive.server2.enable.doAs` is `true` and `hive.server2.authentication` verifies user identities (any recognized type other than `NONE`/`NOSASL`), because executor-side data access still runs as the server's own service identity rather than the connecting user (SPARK-5159). Set `spark.sql.hive.thriftServer.allowIneffectiveDoAs` to `true` to acknowledge the limitation and silence the warning. Spark 5.0 is expected to refuse to start on this configuration unless that option is set.
- Since Spark 4.4, `UPDATE` and `MERGE` on a Data Source V2 table fail with `DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS` when they assign to a metadata column of the table. This includes `UPDATE SET *` and `INSERT *` in `MERGE WITH SCHEMA EVOLUTION` when the source has a column with the name of a metadata column of the target table. Previously, these assignments passed analysis and were usually ignored. To restore the previous behavior, set `spark.sql.legacy.ignoreMetadataColumnAssignments` to `true`.
- Since Spark 4.4, `CREATE TABLE`, `REPLACE TABLE`, and `ALTER TABLE ... ADD CONSTRAINT` on a Data Source V2 table fail with `USER_DEFINED_FUNCTION_IN_CHECK_CONSTRAINT` when the condition of a CHECK constraint calls a user-defined scalar function, including a Data Source V2 function. `ALTER TABLE ... ADD CONSTRAINT` keeps failing with `UNSUPPORTED_SQL_UDF_USAGE` on a SQL function. Previously, a write could resolve the function name in its own session, so that it enforced another rule or failed (SPARK-60777). To run these statements, change the condition to call only built-in functions. Existing constraints that call a user-defined function are not rejected.
- Since Spark 4.4, a write to a Data Source V2 table with the `GENERATE_COLUMN_VALUES_ON_WRITE` capability uses a modeled connector generation expression when Spark can convert it, for both auto-filling missing generated values and validating provided values. Only when the modeled expression is absent or cannot be converted does Spark read the SQL text. A converted modeled expression is analyzed with ANSI mode on and keeps the explicit and implicit casts stored by the connector. For example, for `b STRING GENERATED ALWAYS AS (coalesce(s, 1))` with `s = '007'`, a convertible modeled expression stored by `CREATE TABLE` with ANSI mode off generates `'007'`; one stored with ANSI mode on generates `'7'`. Folded constants also retain their creation-time results: for example, with ANSI mode off at `CREATE TABLE`, `coalesce(a, CAST('x' AS INT))` can be stored as `COALESCE(a, NULL)` and still generate `NULL` for `a = NULL` under an ANSI writer. These stored casts and constants do not capture every creation-time SQL config. Analysis or evaluation errors in a converted modeled expression fail the write without falling back to SQL text or the writing session's type coercion. There is no config to restore SQL-text-first evaluation of a convertible modeled expression. To preserve an intended result, define the expression with explicit casts and typed literals; for example, use `coalesce(s, '1')` to keep string semantics. Previously, auto-fill used only SQL text. Validation already preferred modeled expressions, but analyzed them under the writing session and compared against the expression before its cast to the column type (SPARK-61495).
- Since Spark 4.4, when a write to a Data Source V2 table reads the SQL text of a generation expression, it parses and analyzes that text with ANSI mode on and the default values of the SQL configs that change how a text reads, such as `spark.sql.parser.escapedStringLiterals`, regardless of the session of the write. Only the following still follow that session: the session time zone, case sensitivity, `spark.sql.timestampType`, `spark.sql.decimalOperations.allowPrecisionLoss`, `spark.sql.timeType.enabled`, the configs that a view also takes from the session that reads it, the functions found through `SET PATH`, and the configs that an expression reads during evaluation, such as `spark.sql.legacy.timeParserPolicy`. Any other config that the parsing or the analysis reads takes its default value, also one that a function reads while it is built, such as `spark.sql.legacy.negativeIndexInArrayInsert`. A text that does not resolve under these settings, such as `flag = 1` on a `BOOLEAN` column, is parsed with the ANSI mode of that session and analyzed under that session, and a text that does not parse under them is parsed under that session. Previously, the session of the write decided how the text read, so a write could silently store a wrong value (SPARK-60757). As a result, when SQL text is read, with `spark.sql.ansi.enabled=false`, also for a table created with that setting, a write can fail with an error such as `CAST_INVALID_INPUT` where Spark 4.3 stored `NULL`, and an implicit cast can change the stored value. The validation of a provided value compares it with the value that the write would store, so a value that only casts to it now fails with `CHECK_CONSTRAINT_VIOLATION`, also with ANSI mode on. For example, for a SQL-only `b STRING GENERATED ALWAYS AS (coalesce(s, 1))` with `s = '007'`, which stores `'7'`, a provided `'07'` fails. A table created with a non-default value of a config such as `spark.sql.parser.escapedStringLiterals` also gets the default reading of its text on every write, without an error. A row that Spark 4.3 stored differently can fail with such an error or with `CHECK_CONSTRAINT_VIOLATION` when a later write provides it again, such as an `INSERT ... SELECT` from the same table. A `DELETE` does not check the generated columns of the rows that it carries. To fix such a table, create a new table with a text that reads as intended under these settings, and copy the other columns into it with `INSERT ... SELECT`. To read the text under the session of the write, as Spark 4.3 does, set `spark.sql.legacy.useCurrentConfigsForGeneratedColumn` to `true`. This flag affects only columns whose SQL text is read; it does not change auto-fill or validation of a convertible modeled expression.
- Since Spark 4.4, `CREATE TABLE` and `REPLACE TABLE` fail with `UNSUPPORTED_EXPRESSION_GENERATED_COLUMN` on a generation expression that the session reads differently than a write does, for example with `spark.sql.parser.escapedStringLiterals=true` or `spark.sql.ansi.enforceReservedKeywords=true`. This also applies to a table without the `GENERATE_COLUMN_VALUES_ON_WRITE` capability, which computes the values itself (SPARK-60757). To restore the previous behavior, set `spark.sql.legacy.useCurrentConfigsForGeneratedColumn` to `true`.
- Since Spark 4.4, `CREATE TABLE` and `REPLACE TABLE` on a Data Source V2 table fail with `AGGREGATE_OR_WINDOW_FUNCTION_IN_CHECK_CONSTRAINT` when the condition of a CHECK constraint calls an aggregate or window function, including a user-defined aggregate function, `grouping`, and `grouping_id`. `ALTER TABLE ... ADD CONSTRAINT` keeps failing with its existing errors, such as `INVALID_WHERE_CONDITION` and `WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE`. Previously, these statements succeeded and every later write to the table failed (SPARK-60800). To run these statements, remove the function from the condition. Existing constraints that call these functions are not rejected.
- Since Spark 4.4, `CREATE TABLE` and `REPLACE TABLE` on a Data Source V2 table fail with `GENERATOR_IN_CHECK_CONSTRAINT` when the condition of a CHECK constraint calls a generator function, such as `explode`, `posexplode`, and `inline`. `ALTER TABLE ... ADD CONSTRAINT` keeps failing with `UNSUPPORTED_GENERATOR.OUTSIDE_SELECT`. Previously, these statements succeeded and every later write to the table failed (SPARK-60821). To run these statements, remove the function from the condition. Existing constraints that call a generator function are not rejected.
- Since Spark 4.4, `CREATE TABLE` and `REPLACE TABLE` fail with `UNSUPPORTED_EXPRESSION_GENERATED_COLUMN` when the data type of a generation expression names its struct fields differently from the column type, in name, including letter case, or in order, for example `named_struct('y', a, 'x', b)`, `named_struct('X', b, 'Y', a)`, or `struct(a, b)` for a `STRUCT<x: INT, y: INT>` column. Previously, such an expression was accepted, although Spark lines up the struct fields by name, with the case sensitivity of the writing session, when it computes the value of a generated column of a Data Source V2 table, and by position when it checks a provided value (SPARK-60857). To line up the fields by position, cast the expression to the column type, for example `CAST(struct(a, b) AS STRUCT<x: INT, y: INT>)`. Existing tables with such an expression are not rejected, and this change does not affect writes to them.
- Since Spark 4.4, `ALTER TABLE ... ADD CONSTRAINT` with a CHECK constraint fails with `EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE` when the target is a view, as it does with the other constraint types. Previously, when the view only projected or filtered a Data Source V2 table, the statement added the constraint to that table after validating only the rows of the view (SPARK-60822). To add the constraint, run the statement on the table.
- Since Spark 4.4, a write to a Data Source V2 table that parses the SQL text of a CHECK constraint binds an unqualified built-in function name to `system.builtin`, regardless of the SQL path and `spark.sql.functionResolution.sessionOrder` (SPARK-60777). Previously, an existing constraint could call another function with the same name.
- Since Spark 4.4, a write to a Data Source V2 table that checks a CHECK constraint through its SQL text parses and analyzes the text with ANSI mode on and the default values of the SQL configs that change how a text reads, such as `spark.sql.parser.escapedStringLiterals` and `spark.sql.ansi.doubleQuotedIdentifiers`, regardless of the session of the write. As for a generation expression, only the session time zone, case sensitivity, `spark.sql.timestampType`, `spark.sql.decimalOperations.allowPrecisionLoss`, `spark.sql.timeType.enabled`, the configs that a view also takes from the session that reads it, the functions found through `SET PATH`, and the configs that an expression reads during evaluation still follow that session. Previously, the session of the write decided how the text read, so a write could store rows that violate the constraint (SPARK-61893). As a result, with `spark.sql.ansi.enabled=false`, a write can fail with an error such as `CAST_INVALID_INPUT` or `ARITHMETIC_OVERFLOW` on a row that the condition cannot evaluate under ANSI mode. An existing constraint that was created with a non-default value of such a config now reads with the default value, without an error, so it can accept rows that it rejected before. For example, `upper("s") <> 'X'` created with `spark.sql.ansi.doubleQuotedIdentifiers=true` now reads `"s"` as a string and accepts every row. To keep such a constraint, drop it and add it again with a condition that reads the same under the default values, such as `upper(s) <> 'X'`. `CREATE TABLE`, `REPLACE TABLE`, and `ALTER TABLE ... ADD CONSTRAINT` fail with `SESSION_DEPENDENT_CHECK_CONSTRAINT` on a condition that the parser reads differently under those default values. This comparison takes ANSI mode from the session, so with `spark.sql.ansi.enabled=false` these statements can still add a condition that a write reading its text analyzes differently or cannot resolve, such as `flag = 1` on a `BOOLEAN` column. A condition that cannot be parsed or resolved on a write fails with `UNRESOLVABLE_CHECK_CONSTRAINT`, which names the constraint. To restore the previous behavior, set `spark.sql.legacy.useCurrentConfigsForCheckConstraint` to `true`.
- Since Spark 4.4, `CREATE TABLE`, `REPLACE TABLE`, and `ALTER TABLE ... ADD CONSTRAINT` on a Data Source V2 table fail with `SUBQUERY_IN_CHECK_CONSTRAINT` when the condition of a CHECK constraint contains a subquery. `ALTER TABLE ... ADD CONSTRAINT` keeps failing with `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION` on a subquery in a lambda function. Previously, most of these statements failed with `INTERNAL_ERROR`, but a subquery that needed no resolution, such as `id > (SELECT 0 AS a)`, was accepted and every write evaluated it again (SPARK-60781). Existing constraints that contain a subquery are not rejected.
- Since Spark 4.4, a CHECK constraint that `ALTER TABLE ... ADD CONSTRAINT` adds to a Data Source V2 table, and whose condition reads the current time, date, catalog, user and the like, such as `ts <= current_timestamp()` or `db = current_database()`, is checked against their values at the time of each write. Previously, it was checked against their values at the time of the `ALTER TABLE`, unless a write could not read back a predicate for its condition, such as one with a lambda function or one that passes a column to `datediff`, `year` or `upper` (SPARK-60032). Such a constraint is stored without a predicate, so each write parses and analyzes its SQL text, as it does for a constraint without a predicate that `CREATE TABLE` adds (SPARK-61893). With `spark.sql.legacy.useCurrentConfigsForCheckConstraint`, a write does so under its own session, and a setting of the write such as `spark.sql.ansi.enforceReservedKeywords`, which reserves `TIME`, or `spark.sql.ansi.doubleQuotedIdentifiers` can then make it fail to parse the text or read it differently. A row-level operation that copies unchanged rows, such as a `DELETE` or `UPDATE` on a copy-on-write table, fails with `CHECK_CONSTRAINT_VIOLATION` on a copied row that no longer satisfies the condition. For example, `ts >= current_timestamp() - INTERVAL 30 DAYS` now fails such a `DELETE` once a copied row is older than 30 days. A condition that Spark detects a write could resolve differently is stored as before, so a write accepts and rejects the same rows for it as before. Examples are conditions that also read a variable, a `CHAR` column, a name with more than one part such as a column qualified by the table name, or a constant that depends on the session time zone, such as `'2024-01-01 00:00:00'` cast to a timestamp. So are conditions with a name such as `current_date` or `user` without parentheses, which a write can read as a column name. A condition whose text the parser settings of the `ALTER TABLE`, such as `spark.sql.ansi.doubleQuotedIdentifiers` or `spark.sql.parser.escapedStringLiterals`, read differently from their default values fails with `SESSION_DEPENDENT_CHECK_CONSTRAINT` (SPARK-61893), and is stored as before only with `spark.sql.legacy.useCurrentConfigsForCheckConstraint`. ANSI mode, `spark.sql.timestampType` and the session time zone are taken from the session for this comparison, as for a generation expression. A condition that reads the current date or time only through a typed literal such as `DATE 'today'` is also stored as before. An existing constraint keeps its stored predicate until it is dropped and added again. `Check.predicate()` is null for a constraint stored without a predicate, so a connector that validates or enforces it itself has to evaluate `Check.predicateSql()`. To restore the previous behavior, set `spark.sql.legacy.freezeCurrentValuesInCheckConstraint` to `true` before adding the constraint. A constraint added without it is not changed.
- Since Spark 4.4, a CHECK constraint, a DEFAULT value or a generation expression of a Data Source V2 table on a cast of a special datetime value, such as `d <= CAST('today' AS DATE)` or `d <= 'today'` for a `DATE` column `d`, is checked or computed at each write. Previously, for a cast to `DATE` or `TIMESTAMP_NTZ`, `CREATE TABLE`, `REPLACE TABLE`, `ALTER TABLE ... ADD COLUMNS` and `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT` failed with `CAST_INVALID_INPUT` when `spark.sql.ansi.enabled` was `true`. When it was `false`, they stored the predicate `d <= NULL`, which accepts every row, or a `NULL` default value or generation expression, so a write stored `NULL` (SPARK-60451). A table created or altered this way keeps what it stored until the constraint is dropped and added again or the default value is set again, and a generated column keeps its stored generation expression until the table is created again. Rows that are already stored keep their values, and data derived from them may need to be recomputed. For a special value other than `'epoch'`, `Check.predicate()` and the expressions of `ColumnDefaultValue` and `GenerationExpression` are null, so a connector that validates or enforces them itself has to evaluate their SQL text.
- Since Spark 4.4, a function created by `CREATE FUNCTION ... AS 'class'` whose class implements `org.apache.spark.sql.connector.catalog.functions.UnboundFunction` and extends either a Hive UDF class (such as `UDF` or `GenericUDF`) or `org.apache.spark.sql.expressions.UserDefinedAggregateFunction` runs as a DataSource V2 function instead of a Hive UDF or Spark UDAF, including functions created in earlier versions. Its result type, argument coercion, and null handling are defined by the V2 implementation selected by `UnboundFunction.bind`. Hive's `@UDFType` and Spark UDAF's `deterministic` property do not control the V2 path. For scalar functions, determinism uses `BoundFunction.isDeterministic()` (default `true`) and the arguments' determinism. A call with constant arguments can therefore become eligible for constant folding during query planning instead of being evaluated per row.
- Since Spark 4.4, casting a `DECIMAL` to `INT`, `SMALLINT`, or `TINYINT` under ANSI mode or with `try_cast` truncates the value toward zero, as the non-ANSI cast already did (SPARK-60843). Previously, such a cast could return a value one too high when the fraction was close enough to 1 to round up as a double: for example, `CAST(CAST('0.999999999999999999' AS DECIMAL(20,18)) AS INT)` returned `1` instead of `0`. At the maximum or minimum of the target type, the same rounding made the cast fail with `CAST_OVERFLOW` (or `try_cast` return `NULL`), as in `CAST(CAST('2147483647.99999999' AS DECIMAL(20,8)) AS INT)`, which now returns `2147483647`. The result depended on how the decimal value was produced, so the same number could cast correctly from a `DECIMAL(18,8)` column but not from a `DECIMAL(20,8)` column.
- Since Spark 4.4, `next_day` and `last_day` fail with `DATETIME_OVERFLOW` when the result is later than the maximum `DATE`, `+5881580-07-11`, and `trunc` fails with it when the result is earlier than the minimum `DATE`, `-5877641-06-23`, regardless of `spark.sql.ansi.enabled`. Previously, these functions silently returned a wrong date, in most cases one at the other end of the `DATE` range; for example, `last_day(DATE'+5881580-07-11')` returned `-5877641-07-12` and `trunc(DATE'-5877641-06-23', 'MONTH')` returned `+5881580-06-20`, while `trunc` to `QUARTER` failed with `ARITHMETIC_OVERFLOW`. `next_day` and `trunc` to `WEEK` also returned a wrong date for the first days of the `DATE` range; for example, `next_day(DATE'-5877641-06-23', 'MO')` and `trunc(DATE'-5877641-07-01', 'WEEK')` returned `-5877641-06-25`, a Thursday, and now return `-5877641-06-29`.
- Since Spark 4.4, a Variant `TIMESTAMP` value is rendered in the session time zone (`spark.sql.session.timeZone`) when it is nested in an array, map, or struct that is cast to `STRING`, in `Dataset.show()`, and in the output of the spark-sql CLI and the Thrift server, as a top-level `CAST(v AS STRING)` already does. Previously, these paths rendered it in UTC. For example, with `spark.sql.session.timeZone` set to `America/Los_Angeles`, `CAST(named_struct('a', CAST(TIMESTAMP'2020-01-01 00:00:00Z' AS VARIANT)) AS STRING)` returns `{"2019-12-31 16:00:00-08:00"}` instead of `{"2020-01-01 00:00:00+00:00"}`. The rendered text carries an explicit offset, so it still denotes the same instant. Sessions in UTC are not affected.
- Since Spark 4.4, a CTE no longer replaces a `DELETE`, `UPDATE` or `MERGE` target that has the same unqualified name, as it already did not replace an `INSERT` target. The statement targets the table or view that it names, or fails with `TABLE_OR_VIEW_NOT_FOUND` when no table or view has that name, while other references to the name in the statement, such as in a `WHERE` subquery or the `MERGE` source, still read the CTE. Previously, the statement could modify the table that the CTE reads: for example, `WITH o AS (TABLE cat.db.orders) DELETE FROM o WHERE id = 1` deleted rows from `cat.db.orders`. To restore the previous behavior, set `spark.sql.legacy.cteSubstituteDmlTarget` to `true`.
- Since Spark 4.4, a column in a SELECT list, including the list of the `|> SELECT` and `|> EXTEND` pipe operators, that references the output of a preceding generator in the same list, such as `tag` in `SELECT explode(tags) AS tag, upper(tag)`, or `col`, the default output name of `explode` without an alias, in `SELECT explode(tags), upper(col)`, resolves to the generator output even if an outer query column, a SQL function parameter, or a SQL variable has the same name. Previously, it resolved to the outer query column, the SQL function parameter, or the SQL variable. For example, in the body `SELECT explode(split(col, ' ')), col` of a SQL table function with a parameter `col`, the second `col` now returns each word instead of the parameter value. A SELECT list with aggregation is not affected, as it cannot reference the generator output. A generator call that cannot be recognized before it is resolved, such as `builtin.explode` or a call to a temporary or persistent generator function, is covered only when it has a multi-alias, or a single alias while `spark.sql.lateralColumnAlias.enableImplicitResolution` is `true`. To restore the previous behavior, set `spark.sql.analyzer.preferGeneratorAliasOverOuterReferenceAndVariable` to `false`.
- Since Spark 4.4, in a session with Hive support, `CREATE VIEW` and `ALTER VIEW ... AS` on a DS v2 view catalog fail when the view references a temporary view, temporary function or temporary variable, has an auto-generated column alias, or references itself, as they do in a session without Hive support. Previously, a session with Hive support created such a view. To allow auto-generated column aliases, set `spark.sql.legacy.allowAutoGeneratedAliasForView` to `true`. To allow temporary variables that the view reads through an `IDENTIFIER` clause, set `spark.sql.legacy.allowSessionVariableInPersistedView` to `true`; a plain reference to a temporary variable, such as `SELECT tmp_var`, still fails.
- Since Spark 4.4, `ALTER VIEW ... WITH SCHEMA EVOLUTION` on a view defined with a column list, such as `CREATE VIEW v (a, b) AS SELECT ...`, stores `WITH SCHEMA TYPE EVOLUTION` and keeps the column list, as the `ALTER VIEW` documentation says and as `CREATE VIEW ... WITH SCHEMA EVOLUTION` with a column list already does. Previously it stored `WITH SCHEMA EVOLUTION` and dropped the column list, so the view was read without it and its columns took the names of its query's output columns; a column list that reordered columns could then silently swap their values. As a result, such a view keeps its listed columns and no longer picks up columns added to its query, and a query on it fails with `INCOMPATIBLE_VIEW_SCHEMA_CHANGE` when its query, such as `SELECT *`, still runs but no longer returns a column under a name it returned when the view was defined, for example after a source table drops or renames that column; for a view in the session catalog, such a query succeeded after the same `ALTER VIEW` in earlier versions. A view created by an earlier version counts as having a column list when it is not `WITH SCHEMA EVOLUTION`, stores one query column name per column, and those names differ from its column names, so one whose column list repeats its query's column names still becomes `WITH SCHEMA EVOLUTION`. Views without a column list still become `WITH SCHEMA EVOLUTION`, except a view that is not `WITH SCHEMA EVOLUTION` and keeps stale query column names from an earlier version that differ from its column names but have as many entries, and a view that Spark 4.4 or later created with a column list and an earlier version then redefined with `ALTER VIEW ... AS`; `CREATE OR REPLACE VIEW` or `ALTER VIEW ... AS` repairs either. To restore the previous behavior, set `spark.sql.legacy.viewSchemaModeChange.dropColumnListOnEvolution` to `true`.
- Since Spark 4.4, `to_avro` without a schema derives the Avro schema from the type and nullability that its input has at analysis, as the DataFrame schema reports it, instead of the type the input has after query optimization. Previously, a position that the optimizer or the physical plan made non-nullable was written without the null union of its declared type: for example, the elements or values of an array or map cast that only makes them nullable, or a column that a filter or an inner join condition requires to be not null. Such a position is now written as a union with null and carries a union index, so a reader that decodes these bytes with a schema matching the previous output must update that schema. To derive the schema from the optimized input type again, set `spark.sql.legacy.avro.deriveSchemaFromOptimizedInput` to `true`.
- Since Spark 4.4, `value IN (list)` whose value is a `CHAR` column returns what `value = e1 OR value = e2 OR ...` returns also when these comparisons pad the elements of the list in different ways, for example when the list mixes a `CHAR` column of another length with a `STRING` or `VARCHAR` column or a string literal. Previously, such an IN padded none of its elements, so it could miss rows, and `NOT IN` could keep rows it should drop. For example, when `c CHAR(2)`, `c5 CHAR(5)` and `s STRING` all hold `'a'`, `c IN (c5, s)` now returns `true` instead of `false`. Such an IN is now split into an OR of INs that each refer to its value, so an unaliased subquery whose correlated condition is such an IN gets another column name: `SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN (n2.c5, n2.s)) FROM n1` returns the column `exists(c, c)` instead of `exists(c)`. The elements that are padded the same way share one of these INs when every element of the list is a column of the query that holds the IN, a literal or another deterministic expression of them without a subquery that Spark knows cannot fail. Otherwise, as when an element refers to a column of an outer query in a correlated subquery, or is a function call such as `upper(s)` or `element_at(arr, 10)`, a non-deterministic expression or a subquery, each run of consecutive elements that are padded the same way gets its own IN, so the name can repeat the value more often. The same changes apply when the value is a struct or array column whose type contains `CHAR`, although such an IN could previously pad some of the `CHAR` fields and elements of its value and list. A list element that is a column of an outer query, in a correlated subquery, is still compared without padding, so an IN with such an element can still return other results than the OR of its equalities. A query or view that refers to the generated name must use the new one, or give the subquery an explicit alias. To restore the previous behavior, set `spark.sql.legacy.noCharPaddingInMixedInList` to `true`. For a value that is a struct or an array of structs, the config keeps the fixes Spark 4.4 makes to the padding of struct values, which pad every `CHAR` field that needs it and keep a `NULL` struct `NULL`, so such an IN can still return other results than in Spark 4.3.

## Upgrading from Spark SQL 4.3.0 to 4.3.1

- Since Spark 4.3.1, `spark.sql.execution.arrow.pythonUDF.columnarInput.enabled` is `false` by default: Arrow-based Python UDFs read rows from an Arrow-backed upstream operator, such as a Data Source V2 scan or the Arrow cache, as in Spark 4.1. With columnar input, they kept the columns that they pass through until the results of their batch came back from Python, and failed or returned wrong results when the operator reused or released the vectors of the batch in the meantime. To enable columnar input again, set `spark.sql.execution.arrow.pythonUDF.columnarInput.enabled` to `true`.

## Upgrading from Spark SQL 4.2 to 4.3

- Since Spark 4.3, map-typed arguments to distinct aggregates are normalized by key order. As a result, `COUNT(DISTINCT m)` treats maps with the same entries in different orders as the same value, and aggregates that return distinct input values, such as `COLLECT_LIST(DISTINCT m)`, return maps sorted by key.
- Since Spark 4.3, zero-length files are skipped during Parquet schema inference instead of failing with a `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` error.
- Since Spark 4.3, metrics produced by `Dataset.observe` include values from only the last successful task attempts instead of aggregating values from all attempts. To restore the previous behavior, set `spark.sql.legacy.observeMetricsAggregateAllAttempts` to `true`.
- Since Spark 4.3, the configuration key `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled` has been renamed to `spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys.enabled` to reflect that it now applies to storage-partitioned joins, aggregates, and windows. The old key continues to work as an alias.
- Since Spark 4.3, the Spark Thrift Server rejects setting JVM system properties through the `set:system:` session configuration overlay (for example, in a JDBC connection string). To restore the previous behavior, set `spark.sql.legacy.hive.thriftServer.allowSettingSystemProperties` to `true`.
- Since Spark 4.3, the adaptive execution rule `org.apache.spark.sql.execution.adaptive.DynamicJoinSelection` has been renamed to `DemoteBroadcastHashJoin`, which now only demotes broadcast hash joins (emitting `NO_BROADCAST_HASH`). Its selection of shuffled hash join over sort merge join has moved to a new physical rule gated by `spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.enabled` (default `true`). If you previously disabled the shuffled-hash-join preference by listing `org.apache.spark.sql.execution.adaptive.DynamicJoinSelection` in `spark.sql.adaptive.optimizer.excludedRules`, that name no longer matches any rule (unknown names are silently ignored); set `spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.enabled` to `false` instead.
- Since Spark 4.3, the optimizer rule `MergeSubplans` has moved from package `org.apache.spark.sql.catalyst.optimizer` to `org.apache.spark.sql.execution.planmerging`, so its fully qualified name is now `org.apache.spark.sql.execution.planmerging.MergeSubplans` (the rule was itself renamed from `MergeScalarSubqueries` to `MergeSubplans` in Spark 4.2). If you previously disabled it by listing `org.apache.spark.sql.catalyst.optimizer.MergeSubplans`, or the older `org.apache.spark.sql.catalyst.optimizer.MergeScalarSubqueries`, in `spark.sql.optimizer.excludedRules`, that name no longer matches any rule (unknown names are silently ignored); use `org.apache.spark.sql.execution.planmerging.MergeSubplans` instead.
- Since Spark 4.3, `spark.sql.execution.replaceHashWithSortAgg` defaults to `true`. Spark now replaces a hash-based aggregate with a sort aggregate when the aggregate's child is already sorted on the grouping keys. To restore the previous behavior, set `spark.sql.execution.replaceHashWithSortAgg` to `false`.
- Since Spark 4.3, `spark.sql.execution.combineAdjacentAggregation` defaults to `true`. Spark now merges an adjacent partial/final aggregate pair (with no shuffle between them) into a single complete-mode aggregate. This setting is independent of `spark.sql.execution.replaceHashWithSortAgg`, so disabling only `replaceHashWithSortAgg` still leaves adjacent aggregation combined; to fully restore the previous partial/final staging, set both `spark.sql.execution.replaceHashWithSortAgg` and `spark.sql.execution.combineAdjacentAggregation` to `false`.
- Since Spark 4.3, the exact `percentile`, `percentile_cont`, and `median` aggregate functions (including their `WITHIN GROUP (ORDER BY ...)` forms) compute the linear interpolation between two neighboring values as `lower + fraction * (higher - lower)` instead of `(1 - fraction) * lower + fraction * higher`. The two are equal in exact arithmetic, but the new form is monotonically non-decreasing in the requested percentage and avoids a rounding error the old form could introduce. As a result these functions may return a value that differs from earlier releases in the last ULP. `percentile_disc` and `percentile_approx` are unaffected.
- Since Spark 4.3, non-deterministic filters (for example predicates involving `rand()`) are no longer pushed down to DataSource V2 sources: neither at query compilation to sources that implement `SupportsPushDownV2Filters`, nor as runtime filters to sources that implement `SupportsRuntimeV2Filtering`; they are evaluated by Spark after the scan instead. This prevents a source from evaluating such a predicate a different number of times than Spark, or using it for pruning while also returning it for post-scan re-evaluation.
- Since Spark 4.3, the new `COMMENT ON COLUMN ... IS NULL` syntax removes a column comment by passing a `null` comment to `TableChange.updateColumnComment(String[], String)`, so a `UpdateColumnComment` table change may now carry a `null` `newComment()`. Previously `newComment()` was always non-null. DataSource V2 catalogs that handle `UpdateColumnComment` should null-check `newComment()` and treat `null` as "remove the column comment" (mirroring how `UpdateColumnDefaultValue` already carries a `null` value to drop a default).
- Since Spark 4.3, `unix_seconds`, `unix_millis`, and `unix_micros` accept `TIMESTAMP_NTZ` and the nanosecond-precision timestamp types directly, reading them with no time-zone shift. Previously these functions accepted only `TIMESTAMP_LTZ`; a `TIMESTAMP_NTZ` or nanosecond-timestamp argument was rejected with a `DATATYPE_MISMATCH` error. This is a new capability and does not change the result of any query that previously succeeded.
- Since Spark 4.3, `hash()` and `xxhash64()` include the `days` field of `CalendarInterval` when computing the hash, so their output for interval values differs from earlier releases. Previously the codegen path dropped `days`, disagreeing with interpreted evaluation.
- Since Spark 4.3, when a `SELECT` or `INSERT` statement references the same table more than once with different `WITH (...)` options (for example a self-join, or `INSERT INTO t WITH (...) SELECT * FROM t WITH (...)`), each reference now uses its own options instead of the second reference silently inheriting the first reference's options via the analyzer's relation cache.
- Since Spark 4.3, `DataFrameWriter.save()` on a `SupportsCatalogOptions` source loads its write target with the required `TableWritePrivilege`s (`INSERT`, or `INSERT` and `DELETE` for `SaveMode.Overwrite`), matching `insertInto` and `saveAsTable`. A catalog that enforces these privileges may now reject an unauthorized `save()` that previously bypassed this authorization check.
- Since Spark 4.3, the Spark-recognized time-travel options (`versionAsOf` and `timestampAsOf`, or the keys configured by `spark.sql.timeTravelVersionKey` and `spark.sql.timeTravelTimestampKey`) are rejected with `UNSUPPORTED_FEATURE.TIME_TRAVEL` on catalog-backed Data Source V2 writes, including table creation and replacement through `DataFrameWriterV2`, because writes must target the current table state rather than a historical version. Previously, Spark passed them to the connector as ordinary write options.
- Since Spark 4.3, `HAVING` is evaluated before window functions when the `SELECT` list also contains generator functions such as `explode`. Previously, window functions could include groups removed by `HAVING` and produce incorrect results.
- Since Spark 4.3, the Spark Connect session errors `INVALID_HANDLE.SESSION_CHANGED`/`SESSION_CLOSED`/`SESSION_NOT_FOUND` carry SQLSTATE `08003` instead of `HY000`; the condition names are unchanged. Code matching these errors on SQLSTATE should match `08003` or class `08`.
- Since Spark 4.3, [Declarative Pipelines](declarative-pipelines-programming-guide.html) honors `spark.sql.caseSensitive` when inferring and evolving pipeline table schemas. Under case-insensitive resolution (the default), column names that differ only in case now identify the same column: flows writing to one table contribute a single column rather than one per spelling, and a column that differs only in case from one already persisted in the target is written to that column instead of being added alongside it. Previously such names were always treated as distinct, producing a table schema that Spark's own resolver could not disambiguate and that could fail later with errors such as `COLUMN_ALREADY_EXISTS` or `AMBIGUOUS_REFERENCE`. When two flows' columns fold together but their types are incompatible, the update now fails at validation with `UNABLE_TO_INFER_PIPELINE_TABLE_SCHEMA`. Where the spellings differ, the surviving one comes from the flow with the lowest identifier. An explicitly declared table schema keeps its spelling over the inferred one. Incremental streaming tables keep the persisted spelling of an existing column; materialized views re-infer the schema on every update. Set `spark.sql.caseSensitive` to `true` to keep names differing only in case distinct, as before.
- Since Spark 4.3, all flows writing to the same pipeline table must agree on the effective `spark.sql.caseSensitive`, which each flow takes from its own SQL configuration (a `SET` in pipeline source, which never reaches the session) and otherwise from the session. A disagreement fails the update with `CONFLICTING_PIPELINE_FLOW_CASE_SENSITIVITY`, because that value decides whether names differing only in case identify the same column and would otherwise make the table's schema depend on the order the flows are evaluated in. Set `spark.sql.caseSensitive` to the same value for every flow writing to the table, remembering that a flow which does not set it inherits the session's value.
- Since Spark 4.3, Spark fixes a correctness bug in the Data Source V2 `PartitionPredicate` introduced in Spark 4.2.0. For scans, `PartitionPredicate` is the additional predicate type Spark sends during the second pass of iterative pushdown. When a data source opts into iterative pushdown by returning `true` from `supportsIterativePushdown()`, Spark may call its pushdown API again with a `PartitionPredicate` that evaluates a filter against the full partition key described by `Table.partitioning()`. Spark also uses `PartitionPredicate` separately for metadata-only `DELETE`. On either path, once the data source accepts the predicate, there is no later evaluator for the condition. In Spark 4.2.0, `PartitionPredicate.eval(InternalRow)` incorrectly returned `true` when evaluation failed, for example when an ANSI cast of a partition value failed, or when the partition key width did not match `Table.partitioning()`. This could produce incorrect results in two ways:
  - For a `SELECT` over partitions `dep = 'hr'` and `dep = '1'` with the filter `CAST(dep AS INT) = 1`, evaluating the predicate for `dep = 'hr'` fails. Returning `true` kept that partition, and because Spark had removed the post-scan filter, the query incorrectly returned its rows.
  - For a metadata-only `DELETE` with the same condition, returning `true` could delete the `dep = 'hr'` partition even though the condition never matched it.
  Spark now propagates the evaluation error in these cases. Queries that previously returned an incorrect result may therefore fail, and the error can surface while the scan is built rather than while rows are read. Runtime filters are unaffected because Spark still evaluates their condition after pruning.
- Since Spark 4.3, when the preview flag `spark.sql.timestampNanosTypes.enabled` is `true`, Parquet schema inference maps `INT64 (TIMESTAMP(NANOS, true))` columns to `TIMESTAMP_LTZ(9)` and `INT64 (TIMESTAMP(NANOS, false))` columns to `TIMESTAMP_NTZ(9)`, instead of failing with `PARQUET_TYPE_ILLEGAL`. `spark.sql.legacy.parquet.nanosAsLong` still takes precedence: while it is `true`, these columns are inferred as `BIGINT` holding the number of nanoseconds since the epoch, so leave it set to keep the previous behavior. To migrate a workflow that relies on it, set `spark.sql.timestampNanosTypes.enabled` to `true` and `spark.sql.legacy.parquet.nanosAsLong` to `false` (the default), and update code that expects `BIGINT`. An explicit `BIGINT` read schema still returns the raw nanoseconds, and so does a table created while `spark.sql.legacy.parquet.nanosAsLong` was `true`, because its stored schema says `BIGINT`; recreate such tables to pick up the new types. A view defined directly over such files while `spark.sql.legacy.parquet.nanosAsLong` was `true` fails to resolve after the change and must be recreated, unless it was created `WITH SCHEMA EVOLUTION` or `WITH SCHEMA TYPE EVOLUTION`, in which case its column type changes too. To convert existing `BIGINT` values, use `timestamp_nanos(col)` for `TIMESTAMP_LTZ(9)`. For `TIMESTAMP_NTZ(9)`, run `CAST(timestamp_nanos(col) AS TIMESTAMP_NTZ(9))` while `spark.sql.session.timeZone` is `UTC`: the cast applies the session time zone, so in any other time zone it shifts the values. `CAST(unix_nanos(ts) AS BIGINT)` converts back.
- Since Spark 4.3, `corr` returns `NULL` instead of failing with `DIVIDE_BY_ZERO` in ANSI mode when either input column has zero variance over two or more rows, for example a constant column. In non-ANSI mode, the result is `NULL` as before.

## Upgrading from Spark SQL 4.2.1 to 4.2.2

- Since Spark 4.2.2, `spark.sql.execution.arrow.pythonUDF.columnarInput.enabled` is `false` by default: Arrow-based Python UDFs read rows from an Arrow-backed upstream operator, such as a Data Source V2 scan, as in Spark 4.1. With columnar input, they kept the columns that they pass through until the results of their batch came back from Python, and failed or returned wrong results when the operator reused or released the vectors of the batch in the meantime. To enable columnar input again, set `spark.sql.execution.arrow.pythonUDF.columnarInput.enabled` to `true`.

## Upgrading from Spark SQL 4.2.0 to 4.2.1

- Spark 4.2.0 contains a correctness bug in the Data Source V2 `PartitionPredicate`. For scans, `PartitionPredicate` is the additional predicate type Spark sends during the second pass of iterative pushdown. When a data source opts into iterative pushdown by returning `true` from `supportsIterativePushdown()`, Spark may call its pushdown API again with a `PartitionPredicate` that evaluates a filter against the full partition key described by `Table.partitioning()`. Spark also uses `PartitionPredicate` separately for metadata-only `DELETE`. On either path, once the data source accepts the predicate, there is no later evaluator for the condition. In Spark 4.2.0, `PartitionPredicate.eval(InternalRow)` incorrectly returns `true` when evaluation fails, for example when an ANSI cast of a partition value fails, or when the partition key width does not match `Table.partitioning()`. This can produce incorrect results in two ways:
  - For a `SELECT` over partitions `dep = 'hr'` and `dep = '1'` with the filter `CAST(dep AS INT) = 1`, evaluating the predicate for `dep = 'hr'` fails. Returning `true` keeps that partition, and because Spark removes the post-scan filter, the query incorrectly returns its rows.
  - For a metadata-only `DELETE` with the same condition, returning `true` can delete the `dep = 'hr'` partition even though the condition never matches it.
  Spark 4.2.1 propagates the evaluation error in these cases. Queries that previously returned an incorrect result may therefore fail, and the error can surface while the scan is built rather than while rows are read. Runtime filters are unaffected because Spark still evaluates their condition after pruning.

## Upgrading from Spark SQL 4.1 to 4.2

- Since Spark 4.2, V2 scans no longer group input splits that share a reported partition key into one task unless an operator needs that grouping, such as a storage-partitioned join (SPARK-55092). Scans below a shuffle, or with no consumer that uses their partitioning, now run one task per split, which can add task overhead for connectors that report many small splits per key. Before 4.2, grouping multiple splits into one task also dropped their reported ordering.
- Since Spark 4.2, Spark enables order-independent checksums for shuffle outputs by default to detect data inconsistencies during indeterminate shuffle stage retries. If a checksum mismatch is detected, Spark rolls back and re-executes all succeeding stages that depend on the shuffle output. If rolling back is not possible for some succeeding stages, the job will fail. To restore the previous behavior, set `spark.sql.shuffle.orderIndependentChecksum.enabled` and `spark.sql.shuffle.orderIndependentChecksum.enableFullRetryOnMismatch` to `false`.
- Since Spark 4.2, support for Derby JDBC datasource is deprecated.
- Since Spark 4.2, a new default method `mergeWith` has been added to the `CustomTaskMetric` interface. The default implementation sums the two metric values, which is correct for count-type metrics. Data source connector implementations that report non-additive metrics (e.g., maximum, average, compression ratio, or gauge values) must override `mergeWith` to provide correct merge semantics.
- Since Spark 4.2, the virtual `system` catalog hosts the new `system.builtin` and `system.session` namespaces. `system.builtin` exposes built-in functions and functions injected through `SparkSessionExtensions`; `system.session` exposes temporary views, temporary functions, and session variables created in the current session. As a result, 2-part references like `builtin.func()` and `session.func()` now follow a mini-path that tries the system namespace first and the current catalog second, so a persistent schema named `builtin` or `session` is no longer reached by `builtin.func()` / `session.func()` when the system namespace contains an object of the same name. To restore the previous behavior in Spark 4.2 and 4.3 (current catalog first), set `spark.sql.legacy.persistentCatalogFirst` to `true`; Spark 4.4 makes this the default. Persistent schemas with these names are still allowed but should be reached with an explicit catalog prefix (for example, `spark_catalog.session.x`). See [Reserved system names](sql-ref-identifier.html#reserved-system-names).
- Since Spark 4.2, `CREATE TEMPORARY VIEW`, `CREATE TEMPORARY FUNCTION`, and the corresponding `DROP` statements accept the `session` and `system.session` qualifiers on the object name (in addition to the previously supported unqualified form); for example, `CREATE TEMPORARY VIEW system.session.v AS ...` and `DROP TEMPORARY FUNCTION session.f` are now valid. Any other qualifier on a temporary object is rejected with `INVALID_TEMP_OBJ_QUALIFIER`.
- Since Spark 4.2, the SQL standard `PATH` feature is available: the `SET PATH` statement, the `current_path()` function, path-based resolution of unqualified routines, tables, views, and session variables, and the configurations `spark.sql.path.enabled` (default `false`) and `spark.sql.defaultPath`. The feature is opt-in; when `spark.sql.path.enabled` is `false`, unqualified resolution falls back to a fixed default path and `SET PATH` is rejected with `UNSUPPORTED_FEATURE.SET_PATH_WHEN_DISABLED`. See [SET PATH](sql-ref-syntax-aux-conf-mgmt-set-path.html) and [Name Resolution](sql-ref-name-resolution.html).
- Since Spark 4.2, duplicate Common Table Expression (CTE) names within a single `WITH` clause are detected case-insensitively at parse time, so names that differ only in case (for example, `WITH a AS (...), A AS (...)`) are rejected with `DUPLICATED_CTE_NAMES`. This check is always case-insensitive and does not depend on `spark.sql.caseSensitive`. Rename the conflicting CTEs.
- Since Spark 4.2, `NATURAL JOIN` honors the `spark.sql.caseSensitive` configuration when determining the common columns to join on. This can change which columns are used as join keys, and therefore the query result, when column names differ only in case.
- Since Spark 4.2, when a SQL UDF has a parameter whose name matches a parameterless built-in function (`current_user`, `current_date`, `current_time`, `current_timestamp`, `user`, `session_user`, `grouping__id`), a bare reference to that name in the function body resolves to the built-in function instead of the parameter, matching the documented name resolution rules. Rename the parameter to avoid the collision, or set `spark.sql.legacy.allowUdfParameterToShadowParameterlessFunction` to `true` to restore the previous behavior.
- Since Spark 4.2, `SET CATALOG <name>` resolves a bare (unquoted) name as a session variable first, using the variable's value as the catalog name when such a variable exists, and otherwise treats the name as a literal catalog name. Use a string literal (`SET CATALOG 'name'`) to force it to be interpreted literally.
- Since Spark 4.2, when an error occurs while collecting observed metrics, `Observation.get` raises the underlying exception (for example, `SparkRuntimeException` in Scala or `PySparkException` in Python) instead of silently returning an empty result. Add error handling if your code relied on receiving an empty result on failure.
- Since Spark 4.2, `GROUP BY GROUPING SETS (())` (and the equivalent empty `GROUP BY CUBE()` / `GROUP BY ROLLUP()`) is treated as a grand total and returns one row over empty input, matching an aggregation with no `GROUP BY` clause; previously it returned no rows. To restore the previous behavior, set `spark.sql.analyzer.lowerEmptyGroupingSetToGlobalAggregate.enabled` to `false`.

## Upgrading from Spark SQL 4.0 to 4.1

- Since Spark 4.1, the Parquet reader no longer assumes all struct values to be null, if all the requested fields are missing in the parquet file. The new default behavior is to read an additional struct field that is present in the file to determine nullness. To restore the previous behavior, set `spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing` to `true`.
- Since Spark 4.1, the Spark Thrift Server returns the corrected 1-based ORDINAL_POSITION in the result of GetColumns operation, instead of the wrongly 0-based. To restore the previous behavior, set `spark.sql.legacy.hive.thriftServer.useZeroBasedColumnOrdinalPosition` to `true`.

## Upgrading from Spark SQL 3.5 to 4.0

- Since Spark 4.0, `spark.sql.ansi.enabled` is on by default. To restore the previous behavior, set `spark.sql.ansi.enabled` to `false` or `SPARK_ANSI_SQL_MODE` to `false`.
- Since Spark 4.0, `CREATE TABLE` syntax without `USING` and `STORED AS` will use the value of `spark.sql.sources.default` as the table provider instead of `Hive`. To restore the previous behavior, set `spark.sql.legacy.createHiveTableByDefault` to `true` or `SPARK_SQL_LEGACY_CREATE_HIVE_TABLE` to `true`.
- Since Spark 4.0, the default behaviour when inserting elements in a map is changed to first normalize keys -0.0 to 0.0. The affected SQL functions are `create_map`, `map_from_arrays`, `map_from_entries`, and `map_concat`. To restore the previous behaviour, set `spark.sql.legacy.disableMapKeyNormalization` to `true`.
- Since Spark 4.0, the default value of `spark.sql.maxSinglePartitionBytes` is changed from `Long.MaxValue` to `128m`. To restore the previous behavior, set `spark.sql.maxSinglePartitionBytes` to `9223372036854775807`(`Long.MaxValue`).
- Since Spark 4.0, any read of SQL tables takes into consideration the SQL configs `spark.sql.files.ignoreCorruptFiles`/`spark.sql.files.ignoreMissingFiles` instead of the core config `spark.files.ignoreCorruptFiles`/`spark.files.ignoreMissingFiles`.
- Since Spark 4.0, when reading SQL tables hits `org.apache.hadoop.security.AccessControlException` and `org.apache.hadoop.hdfs.BlockMissingException`, the exception will be thrown and fail the task, even if `spark.sql.files.ignoreCorruptFiles` is set to `true`.
- Since Spark 4.0, `spark.sql.hive.metastore` drops the support of Hive prior to 2.0.0 as they require JDK 8 that Spark does not support anymore. Users should migrate to higher versions.
- Since Spark 4.0, Spark removes `hive-llap-common` dependency. To restore the previous behavior, add `hive-llap-common` jar to the class path.
- Since Spark 4.0, `spark.sql.parquet.compression.codec` drops the support of codec name `lz4raw`, please use `lz4_raw` instead.
- Since Spark 4.0, when overflowing during casting timestamp to byte/short/int under non-ansi mode, Spark will return null instead a wrapping value.
- Since Spark 4.0, the `encode()` and `decode()` functions support only the following charsets 'US-ASCII', 'ISO-8859-1', 'UTF-8', 'UTF-16BE', 'UTF-16LE', 'UTF-16', 'UTF-32'. To restore the previous behavior when the function accepts charsets of the current JDK used by Spark, set `spark.sql.legacy.javaCharsets` to `true`.
- Since Spark 4.0, the `encode()` and `decode()` functions raise `MALFORMED_CHARACTER_CODING` error when handling unmappable characters, while in Spark 3.5 and earlier versions, these characters will be replaced with mojibakes. To restore the previous behavior, set `spark.sql.legacy.codingErrorAction` to `true`. For example, if you try to `decode` a string value `tést` / [116, -23, 115, 116] (encoded in latin1) with 'UTF-8', you get `t�st`.
- Since Spark 4.0, the legacy datetime rebasing SQL configs with the prefix `spark.sql.legacy` are removed. To restore the previous behavior, use the following configs:
  - `spark.sql.parquet.int96RebaseModeInWrite` instead of `spark.sql.legacy.parquet.int96RebaseModeInWrite`
  - `spark.sql.parquet.datetimeRebaseModeInWrite` instead of `spark.sql.legacy.parquet.datetimeRebaseModeInWrite`
  - `spark.sql.parquet.int96RebaseModeInRead` instead of `spark.sql.legacy.parquet.int96RebaseModeInRead`
  - `spark.sql.avro.datetimeRebaseModeInWrite` instead of `spark.sql.legacy.avro.datetimeRebaseModeInWrite`
  - `spark.sql.avro.datetimeRebaseModeInRead` instead of `spark.sql.legacy.avro.datetimeRebaseModeInRead`
- Since Spark 4.0, the default value of `spark.sql.orc.compression.codec` is changed from `snappy` to `zstd`. To restore the previous behavior, set `spark.sql.orc.compression.codec` to `snappy`.
- Since Spark 4.0, the SQL config `spark.sql.legacy.allowZeroIndexInFormatString` is deprecated. Consider to change `strfmt` of the `format_string` function to use 1-based indexes. The first argument must be referenced by `1$`, the second by `2$`, etc.
- Since Spark 4.0, Postgres JDBC datasource will read JDBC read TIMESTAMP WITH TIME ZONE as TimestampType regardless of the JDBC read option `preferTimestampNTZ`, while in 3.5 and previous, TimestampNTZType when `preferTimestampNTZ=true`. To restore the previous behavior, set `spark.sql.legacy.postgres.datetimeMapping.enabled` to `true`.
- Since Spark 4.0, Postgres JDBC datasource will write TimestampType as TIMESTAMP WITH TIME ZONE, while in 3.5 and previous, it wrote as TIMESTAMP a.k.a. TIMESTAMP WITHOUT TIME ZONE. To restore the previous behavior, set `spark.sql.legacy.postgres.datetimeMapping.enabled` to `true`.
- Since Spark 4.0, MySQL JDBC datasource will read TIMESTAMP as TimestampType regardless of the JDBC read option `preferTimestampNTZ`, while in 3.5 and previous, TimestampNTZType when `preferTimestampNTZ=true`. To restore the previous behavior, set `spark.sql.legacy.mysql.timestampNTZMapping.enabled` to `true`, MySQL DATETIME is not affected.
- Since Spark 4.0, MySQL JDBC datasource will read SMALLINT as ShortType, while in Spark 3.5 and previous, it was read as IntegerType. MEDIUMINT UNSIGNED is read as IntegerType, while in Spark 3.5 and previous, it was read as LongType. To restore the previous behavior, you can cast the column to the old type.
- Since Spark 4.0, MySQL JDBC datasource will read FLOAT as FloatType, while in Spark 3.5 and previous, it was read as DoubleType. To restore the previous behavior, you can cast the column to the old type.
- Since Spark 4.0, MySQL JDBC datasource will read BIT(n > 1) as BinaryType, while in Spark 3.5 and previous, read as LongType. To restore the previous behavior, set `spark.sql.legacy.mysql.bitArrayMapping.enabled` to `true`.
- Since Spark 4.0, MySQL JDBC datasource will write ShortType as SMALLINT, while in Spark 3.5 and previous, write as INTEGER. To restore the previous behavior, you can replace the column with IntegerType whenever before writing.
- Since Spark 4.0, MySQL JDBC datasource will write TimestampNTZType as MySQL DATETIME because they both represent TIMESTAMP WITHOUT TIME ZONE, while in 3.5 and previous, it wrote as MySQL TIMESTAMP. To restore the previous behavior, set `spark.sql.legacy.mysql.timestampNTZMapping.enabled` to `true`.
- Since Spark 4.0, Oracle JDBC datasource will write TimestampType as TIMESTAMP WITH LOCAL TIME ZONE, while in Spark 3.5 and previous, write as TIMESTAMP. To restore the previous behavior, set `spark.sql.legacy.oracle.timestampMapping.enabled` to `true`.
- Since Spark 4.0, MsSQL Server JDBC datasource will read TINYINT as ShortType, while in Spark 3.5 and previous, read as IntegerType. To restore the previous behavior, set `spark.sql.legacy.mssqlserver.numericMapping.enabled` to `true`.
- Since Spark 4.0, MsSQL Server JDBC datasource will read DATETIMEOFFSET as TimestampType, while in Spark 3.5 and previous, read as StringType. To restore the previous behavior, set `spark.sql.legacy.mssqlserver.datetimeoffsetMapping.enabled` to `true`.
- Since Spark 4.0, DB2 JDBC datasource will read SMALLINT as ShortType, while in Spark 3.5 and previous, it was read as IntegerType. To restore the previous behavior, set `spark.sql.legacy.db2.numericMapping.enabled` to `true`.
- Since Spark 4.0, DB2 JDBC datasource will write BooleanType as BOOLEAN, while in Spark 3.5 and previous, write as CHAR(1). To restore the previous behavior, set `spark.sql.legacy.db2.booleanMapping.enabled` to `true`.
- Since Spark 4.0, The default value for `spark.sql.legacy.ctePrecedencePolicy` has been changed from `EXCEPTION` to `CORRECTED`. Instead of raising an error, inner CTE definitions take precedence over outer definitions.
- Since Spark 4.0, The default value for `spark.sql.legacy.timeParserPolicy` has been changed from `EXCEPTION` to `CORRECTED`. Instead of raising an `INCONSISTENT_BEHAVIOR_CROSS_VERSION` error, `CANNOT_PARSE_TIMESTAMP` will be raised if ANSI mode is enable. `NULL` will be returned if ANSI mode is disabled. See [Datetime Patterns for Formatting and Parsing](sql-ref-datetime-pattern.html).
- Since Spark 4.0, A bug falsely allowing `!` instead of `NOT` when `!` is not a prefix operator has been fixed. Clauses such as `expr ! IN (...)`, `expr ! BETWEEN ...`, or `col ! NULL` now raise syntax errors. To restore the previous behavior, set `spark.sql.legacy.bangEqualsNot` to `true`. 
- Since Spark 4.0, By default views tolerate column type changes in the query and compensate with casts. To restore the previous behavior, allowing up-casts only, set `spark.sql.legacy.viewSchemaCompensation` to `false`.
- Since Spark 4.0, Views allow control over how they react to underlying query changes. By default views tolerate column type changes in the query and compensate with casts. To disable this feature set `spark.sql.legacy.viewSchemaBindingMode` to `false`. This also removes the clause from `DESCRIBE EXTENDED` and `SHOW CREATE TABLE`.
- Since Spark 4.0, The Storage-Partitioned Join feature flag `spark.sql.sources.v2.bucketing.pushPartValues.enabled` is set to `true`. To restore the previous behavior, set `spark.sql.sources.v2.bucketing.pushPartValues.enabled` to `false`.
- Since Spark 4.0, the `sentences` function uses `Locale(language)` instead of `Locale.US` when `language` parameter is not `NULL` and `country` parameter is `NULL`.
- Since Spark 4.0, reading from a file source table will correctly respect query options, e.g. delimiters. Previously, the first query plan was cached and subsequent option changes ignored. To restore the previous behavior, set `spark.sql.legacy.readFileSourceTableCacheIgnoreOptions` to `true`.

## Upgrading from Spark SQL 3.5.3 to 3.5.4

- Since Spark 3.5.4, when reading SQL tables hits `org.apache.hadoop.security.AccessControlException` and `org.apache.hadoop.hdfs.BlockMissingException`, the exception will be thrown and fail the task, even if `spark.sql.files.ignoreCorruptFiles` is set to `true`.

## Upgrading from Spark SQL 3.5.1 to 3.5.2

- Since 3.5.2, MySQL JDBC datasource will read TINYINT UNSIGNED as ShortType, while in 3.5.1, it was wrongly read as ByteType.

## Upgrading from Spark SQL 3.5.0 to 3.5.1

- Since Spark 3.5.1, MySQL JDBC datasource will read TINYINT(n > 1) and TINYINT UNSIGNED as ByteType, while in Spark 3.5.0 and below, they were read as IntegerType. To restore the previous behavior, you can cast the column to the old type.

## Upgrading from Spark SQL 3.4 to 3.5

- Since Spark 3.5, the JDBC options related to DS V2 pushdown are `true` by default. These options include: `pushDownAggregate`, `pushDownLimit`, `pushDownOffset` and `pushDownTableSample`. To restore the legacy behavior, please set them to `false`. e.g. set `spark.sql.catalog.your_catalog_name.pushDownAggregate` to `false`.
- Since Spark 3.5, Spark thrift server will interrupt task when canceling a running statement. To restore the previous behavior, set `spark.sql.thriftServer.interruptOnCancel` to `false`.
- Since Spark 3.5, Row's json and prettyJson methods are moved to `ToJsonUtil`.
- Since Spark 3.5, the `plan` field is moved from `AnalysisException` to `EnhancedAnalysisException`.
- Since Spark 3.5, `spark.sql.optimizer.canChangeCachedPlanOutputPartitioning` is enabled by default. To restore the previous behavior, set `spark.sql.optimizer.canChangeCachedPlanOutputPartitioning` to `false`.
- Since Spark 3.5, the `array_insert` function is 1-based for negative indexes. It inserts new element at the end of input arrays for the index -1. To restore the previous behavior, set `spark.sql.legacy.negativeIndexInArrayInsert` to `true`.
- Since Spark 3.5, the Avro will throw `AnalysisException` when reading Interval types as Date or Timestamp types, or reading Decimal types with lower precision. To restore the legacy behavior, set `spark.sql.legacy.avro.allowIncompatibleSchema` to `true`

## Upgrading from Spark SQL 3.3 to 3.4

  - Since Spark 3.4, INSERT INTO commands with explicit column lists comprising fewer columns than the target table will automatically add the corresponding default values for the remaining columns (or NULL for any column lacking an explicitly-assigned default value). In Spark 3.3 or earlier, these commands would have failed returning errors reporting that the number of provided columns does not match the number of columns in the target table. Note that disabling `spark.sql.defaultColumn.useNullsForMissingDefaultValues` will restore the previous behavior.
  - Since Spark 3.4, Number or Number(\*) from Teradata will be treated as Decimal(38,18). In Spark 3.3 or earlier, Number or Number(\*) from Teradata will be treated as Decimal(38, 0), in which case the fractional part will be removed.
  - Since Spark 3.4, v1 database, table, permanent view and function identifier will include 'spark_catalog' as the catalog name if database is defined, e.g. a table identifier will be: `spark_catalog.default.t`. To restore the legacy behavior, set `spark.sql.legacy.v1IdentifierNoCatalog` to `true`.
  - Since Spark 3.4, when ANSI SQL mode(configuration `spark.sql.ansi.enabled`) is on, Spark SQL always returns NULL result on getting a map value with a non-existing key. In Spark 3.3 or earlier, there will be an error.
  - Since Spark 3.4, the SQL CLI `spark-sql` does not print the prefix `Error in query:` before the error message of `AnalysisException`.
  - Since Spark 3.4, `split` function ignores trailing empty strings when `regex` parameter is empty.
  - Since Spark 3.4, the `to_binary` function throws error for a malformed `str` input. Use `try_to_binary` to tolerate malformed input and return NULL instead.
    - Valid Base64 string should include symbols from in base64 alphabet (A-Za-z0-9+/), optional padding (`=`), and optional whitespaces. Whitespaces are skipped in conversion except when they are preceded by padding symbol(s). If padding is present it should conclude the string and follow rules described in RFC 4648 § 4.
    - Valid hexadecimal strings should include only allowed symbols (0-9A-Fa-f).
    - Valid values for `fmt` are case-insensitive `hex`, `base64`, `utf-8`, `utf8`.
  - Since Spark 3.4, Spark throws only `PartitionsAlreadyExistException` when it creates partitions but some of them exist already. In Spark 3.3 or earlier, Spark can throw either `PartitionsAlreadyExistException` or `PartitionAlreadyExistsException`.
  - Since Spark 3.4, Spark will do validation for partition spec in ALTER PARTITION to follow the behavior of `spark.sql.storeAssignmentPolicy` which may cause an exception if type conversion fails, e.g. `ALTER TABLE .. ADD PARTITION(p='a')` if column `p` is int type. To restore the legacy behavior, set `spark.sql.legacy.skipTypeValidationOnAlterPartition` to `true`.
  - Since Spark 3.4, vectorized readers are enabled by default for the nested data types (array, map and struct). To restore the legacy behavior, set `spark.sql.orc.enableNestedColumnVectorizedReader` and `spark.sql.parquet.enableNestedColumnVectorizedReader` to `false`.
  - Since Spark 3.4, `BinaryType` is not supported in CSV datasource. In Spark 3.3 or earlier, users can write binary columns in CSV datasource, but the output content in CSV files is `Object.toString()` which is meaningless; meanwhile, if users read CSV tables with binary columns, Spark will throw an `Unsupported type: binary` exception.
  - Since Spark 3.4, bloom filter joins are enabled by default. To restore the legacy behavior, set `spark.sql.optimizer.runtime.bloomFilter.enabled` to `false`.
  - Since Spark 3.4, when schema inference on external Parquet files, INT64 timestamps with annotation `isAdjustedToUTC=false` will be inferred as TimestampNTZ type instead of Timestamp type. To restore the legacy behavior, set `spark.sql.parquet.inferTimestampNTZ.enabled` to `false`.
  - Since Spark 3.4, the behavior for `CREATE TABLE AS SELECT ...` is changed from OVERWRITE to APPEND when `spark.sql.legacy.allowNonEmptyLocationInCTAS` is set to `true`. Users are recommended to avoid CTAS with a non-empty table location.

## Upgrading from Spark SQL 3.2 to 3.3

  - Since Spark 3.3, the `histogram_numeric` function in Spark SQL returns an output type of an array of structs (x, y), where the type of the 'x' field in the return value is propagated from the input values consumed in the aggregate function. In Spark 3.2 or earlier, 'x' always had double type. Optionally, use the configuration `spark.sql.legacy.histogramNumericPropagateInputType` since Spark 3.3 to revert back to the previous behavior.

  - Since Spark 3.3, `DayTimeIntervalType` in Spark SQL is mapped to Arrow's `Duration` type in `ArrowWriter` and `ArrowColumnVector` developer APIs. Previously, `DayTimeIntervalType` was mapped to Arrow's `Interval` type which does not match with the types of other languages Spark SQL maps. For example, `DayTimeIntervalType` is mapped to `java.time.Duration` in Java.

  - Since Spark 3.3, the functions `lpad` and `rpad` have been overloaded to support byte sequences. When the first argument is a byte sequence, the optional padding pattern must also be a byte sequence and the result is a BINARY value. The default padding pattern in this case is the zero byte. To restore the legacy behavior of always returning string types, set `spark.sql.legacy.lpadRpadAlwaysReturnString` to `true`.

  - Since Spark 3.3, Spark turns a non-nullable schema into nullable for API `DataFrameReader.schema(schema: StructType).json(jsonDataset: Dataset[String])` and `DataFrameReader.schema(schema: StructType).csv(csvDataset: Dataset[String])` when the schema is specified by the user and contains non-nullable fields. To restore the legacy behavior of respecting the nullability, set `spark.sql.legacy.respectNullabilityInTextDatasetConversion` to `true`.

  - Since Spark 3.3, when the date or timestamp pattern is not specified, Spark converts an input string to a date/timestamp using the `CAST` expression approach. The changes affect CSV/JSON datasources and parsing of partition values. In Spark 3.2 or earlier, when the date or timestamp pattern is not set, Spark uses the default patterns: `yyyy-MM-dd` for dates and `yyyy-MM-dd HH:mm:ss` for timestamps. After the changes, Spark still recognizes the pattern together with

    Date patterns:
      * `[+-]yyyy*`
      * `[+-]yyyy*-[m]m`
      * `[+-]yyyy*-[m]m-[d]d`
      * `[+-]yyyy*-[m]m-[d]d `
      * `[+-]yyyy*-[m]m-[d]d *`
      * `[+-]yyyy*-[m]m-[d]dT*`

    Timestamp patterns:
      * `[+-]yyyy*`
      * `[+-]yyyy*-[m]m`
      * `[+-]yyyy*-[m]m-[d]d`
      * `[+-]yyyy*-[m]m-[d]d `
      * `[+-]yyyy*-[m]m-[d]d [h]h:[m]m:[s]s.[ms][ms][ms][us][us][us][zone_id]`
      * `[+-]yyyy*-[m]m-[d]dT[h]h:[m]m:[s]s.[ms][ms][ms][us][us][us][zone_id]`
      * `[h]h:[m]m:[s]s.[ms][ms][ms][us][us][us][zone_id]`
      * `T[h]h:[m]m:[s]s.[ms][ms][ms][us][us][us][zone_id]`

  - Since Spark 3.3, the `strfmt` in `format_string(strfmt, obj, ...)` and `printf(strfmt, obj, ...)` will no longer support to use `0$` to specify the first argument, the first argument should always reference by `1$` when use argument index to indicating the position of the argument in the argument list.

  - Since Spark 3.3, nulls are written as empty strings in CSV data source by default. In Spark 3.2 or earlier, nulls were written as empty strings as quoted empty strings, `""`. To restore the previous behavior, set `nullValue` to `""`, or set the configuration `spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv` to `true`.

  - Since Spark 3.3, DESCRIBE FUNCTION fails if the function does not exist. In Spark 3.2 or earlier, DESCRIBE FUNCTION can still run and print "Function: func_name not found".

  - Since Spark 3.3, the table property `external` becomes reserved. Certain commands will fail if you specify the `external` property, such as `CREATE TABLE ... TBLPROPERTIES` and `ALTER TABLE ... SET TBLPROPERTIES`. In Spark 3.2 and earlier, the table property `external` is silently ignored. You can set `spark.sql.legacy.notReserveProperties` to `true` to restore the old behavior.

  - Since Spark 3.3, DROP FUNCTION fails if the function name matches one of the built-in functions' name and is not qualified. In Spark 3.2 or earlier, DROP FUNCTION can still drop a persistent function even if the name is not qualified and is the same as a built-in function's name.

  - Since Spark 3.3, when reading values from a JSON attribute defined as `FloatType` or `DoubleType`, the strings `"+Infinity"`, `"+INF"`, and `"-INF"` are now parsed to the appropriate values, in addition to the already supported `"Infinity"` and `"-Infinity"` variations. This change was made to improve consistency with Jackson's parsing of the unquoted versions of these values. Also, the `allowNonNumericNumbers` option is now respected so these strings will now be considered invalid if this option is disabled.

  - Since Spark 3.3, Spark will try to use built-in data source writer instead of Hive serde in `INSERT OVERWRITE DIRECTORY`. This behavior is effective only if `spark.sql.hive.convertMetastoreParquet` or `spark.sql.hive.convertMetastoreOrc` is enabled respectively for Parquet and ORC formats. To restore the behavior before Spark 3.3, you can set `spark.sql.hive.convertMetastoreInsertDir` to `false`.

  - Since Spark 3.3, the precision of the return type of round-like functions has been fixed. This may cause Spark throw `AnalysisException` of the `CANNOT_UP_CAST_DATATYPE` error class when using views created by prior versions. In such cases, you need to recreate the views using ALTER VIEW AS or CREATE OR REPLACE VIEW AS with newer Spark versions.

  - Since Spark 3.3, the `unbase64` function throws error for a malformed `str` input. Use `try_to_binary(<str>, 'base64')` to tolerate malformed input and return NULL instead. In Spark 3.2 and earlier, the `unbase64` function returns a best-efforts result for a malformed `str` input.

  - Since Spark 3.3, when reading Parquet files that were not produced by Spark, Parquet timestamp columns with annotation `isAdjustedToUTC = false` are inferred as TIMESTAMP_NTZ type during schema inference. In Spark 3.2 and earlier, these columns are inferred as TIMESTAMP type. To restore the behavior before Spark 3.3, you can set `spark.sql.parquet.inferTimestampNTZ.enabled` to `false`.

  - Since Spark 3.3.1 and 3.2.3, for `SELECT ... GROUP BY a GROUPING SETS (b)`-style SQL statements, `grouping__id` returns different values from Apache Spark 3.2.0, 3.2.1, 3.2.2, and 3.3.0. It computes based on user-given group-by expressions plus grouping set columns. To restore the behavior before 3.3.1 and 3.2.3, you can set `spark.sql.legacy.groupingIdWithAppendedUserGroupBy`. For details, see [SPARK-40218](https://issues.apache.org/jira/browse/SPARK-40218) and [SPARK-40562](https://issues.apache.org/jira/browse/SPARK-40562).

## Upgrading from Spark SQL 3.1 to 3.2

  - Since Spark 3.2, ADD FILE/JAR/ARCHIVE commands require each path to be enclosed by `"` or `'` if the path contains whitespaces.

  - Since Spark 3.2, all the supported JDBC dialects use StringType for ROWID. In Spark 3.1 or earlier, Oracle dialect uses StringType and the other dialects use LongType.

  - Since Spark 3.2, Parquet files with nanosecond precision for timestamp type (`INT64 (TIMESTAMP(NANOS, true))`) are not readable. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.parquet.nanosAsLong` to `true`. Since Spark 4.3, with the preview flag `spark.sql.timestampNanosTypes.enabled`, these files can be read as nanosecond-precision timestamp types instead; see [Upgrading from Spark SQL 4.2 to 4.3](#upgrading-from-spark-sql-42-to-43).

  - In Spark 3.2, PostgreSQL JDBC dialect uses StringType for MONEY and MONEY[] is not supported due to the JDBC driver for PostgreSQL can't handle those types properly. In Spark 3.1 or earlier, DoubleType and ArrayType of DoubleType are used respectively.

  - In Spark 3.2, `spark.sql.adaptive.enabled` is enabled by default. To restore the behavior before Spark 3.2, you can set `spark.sql.adaptive.enabled` to `false`.

  - In Spark 3.2, the following meta-characters are escaped in the `show()` action. In Spark 3.1 or earlier, the following metacharacters are output as it is.
    * `\n` (new line)
    * `\r` (carriage ret)
    * `\t` (horizontal tab)
    * `\f` (form feed)
    * `\b` (backspace)
    * `\u000B` (vertical tab)
    * `\u0007` (bell)

  - In Spark 3.2, `ALTER TABLE .. RENAME TO PARTITION` throws `PartitionAlreadyExistsException` instead of `AnalysisException` for tables from Hive external when the target partition already exists.

  - In Spark 3.2, script transform default FIELD DELIMIT is `\u0001` for no serde mode, serde property `field.delim` is `\t` for Hive serde mode when user specifies serde. In Spark 3.1 or earlier, the default FIELD DELIMIT is `\t`, serde property `field.delim` is `\u0001` for Hive serde mode when user specifies serde.

  - In Spark 3.2, the auto-generated `Cast` (such as those added by type coercion rules) will be stripped when generating column alias names. E.g., `sql("SELECT floor(1)").columns` will be `FLOOR(1)` instead of `FLOOR(CAST(1 AS DOUBLE))`.

  - In Spark 3.2, the output schema of `SHOW TABLES` becomes `namespace: string, tableName: string, isTemporary: boolean`. In Spark 3.1 or earlier, the `namespace` field was named `database` for the builtin catalog, and there is no `isTemporary` field for v2 catalogs. To restore the old schema with the builtin catalog, you can set `spark.sql.legacy.keepCommandOutputSchema` to `true`.

  - In Spark 3.2, the output schema of `SHOW TABLE EXTENDED` becomes `namespace: string, tableName: string, isTemporary: boolean, information: string`. In Spark 3.1 or earlier, the `namespace` field was named `database` for the builtin catalog, and no change for the v2 catalogs. To restore the old schema with the builtin catalog, you can set `spark.sql.legacy.keepCommandOutputSchema` to `true`.

  - In Spark 3.2, the output schema of `SHOW TBLPROPERTIES` becomes `key: string, value: string` whether you specify the table property key or not. In Spark 3.1 and earlier, the output schema of `SHOW TBLPROPERTIES` is `value: string` when you specify the table property key. To restore the old schema with the builtin catalog, you can set `spark.sql.legacy.keepCommandOutputSchema` to `true`.

  - In Spark 3.2, the output schema of `DESCRIBE NAMESPACE` becomes `info_name: string, info_value: string`. In Spark 3.1 or earlier, the `info_name` field was named `database_description_item` and the `info_value` field was named `database_description_value` for the builtin catalog. To restore the old schema with the builtin catalog, you can set `spark.sql.legacy.keepCommandOutputSchema` to `true`.

  - In Spark 3.2, table refreshing clears cached data of the table as well as of all its dependents such as views while keeping the dependents cached. The following commands perform table refreshing:
    * `ALTER TABLE .. ADD PARTITION`
    * `ALTER TABLE .. RENAME PARTITION`
    * `ALTER TABLE .. DROP PARTITION`
    * `ALTER TABLE .. RECOVER PARTITIONS`
    * `MSCK REPAIR TABLE`
    * `LOAD DATA`
    * `REFRESH TABLE`
    * `TRUNCATE TABLE`
    * and the method `spark.catalog.refreshTable`
  In Spark 3.1 and earlier, table refreshing leaves dependents uncached.

  - In Spark 3.2, the usage of `count(tblName.*)` is blocked to avoid producing ambiguous results. Because `count(*)` and `count(tblName.*)` will output differently if there is any null values. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.allowStarWithSingleTableIdentifierInCount` to `true`.

  - In Spark 3.2, we support typed literals in the partition spec of INSERT and ADD/DROP/RENAME PARTITION. For example, `ADD PARTITION(dt = date'2020-01-01')` adds a partition with date value `2020-01-01`. In Spark 3.1 and earlier, the partition value will be parsed as string value `date '2020-01-01'`, which is an illegal date value, and we add a partition with null value at the end.

  - In Spark 3.2, `DataFrameNaFunctions.replace()` no longer uses exact string match for the input column names, to match the SQL syntax and support qualified column names. Input column name having a dot in the name (not nested) needs to be escaped with backtick \`. Now, it throws `AnalysisException` if the column is not found in the data frame schema. It also throws `IllegalArgumentException` if the input column name is a nested column. In Spark 3.1 and earlier, it used to ignore invalid input column name and nested column name.

  - In Spark 3.2, the dates subtraction expression such as `date1 - date2` returns values of `DayTimeIntervalType`. In Spark 3.1 and earlier, the returned type is `CalendarIntervalType`. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.interval.enabled` to `true`.

  - In Spark 3.2, the timestamps subtraction expression such as `timestamp '2021-03-31 23:48:00' - timestamp '2021-01-01 00:00:00'` returns values of `DayTimeIntervalType`. In Spark 3.1 and earlier, the type of the same expression is `CalendarIntervalType`. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.interval.enabled` to `true`.

  - In Spark 3.2, `CREATE TABLE .. LIKE ..` command can not use reserved properties. You need their specific clauses to specify them, for example, `CREATE TABLE test1 LIKE test LOCATION 'some path'`. You can set `spark.sql.legacy.notReserveProperties` to `true` to ignore the `ParseException`, in this case, these properties will be silently removed, for example: `TBLPROPERTIES('owner'='yao')` will have no effect. In Spark version 3.1 and below, the reserved properties can be used in `CREATE TABLE .. LIKE ..` command but have no side effects, for example, `TBLPROPERTIES('location'='/tmp')` does not change the location of the table but only create a headless property just like `'a'='b'`.

  - In Spark 3.2, `TRANSFORM` operator can't support alias in inputs. In Spark 3.1 and earlier, we can write script transform like `SELECT TRANSFORM(a AS c1, b AS c2) USING 'cat' FROM TBL`.

  - In Spark 3.2, `TRANSFORM` operator can support `ArrayType/MapType/StructType` without Hive SerDe, in this mode, we use `StructsToJson` to convert `ArrayType/MapType/StructType` column to `STRING` and use `JsonToStructs` to parse `STRING` to `ArrayType/MapType/StructType`. In Spark 3.1, Spark just support case `ArrayType/MapType/StructType` column as `STRING` but can't support parse `STRING` to `ArrayType/MapType/StructType` output columns.

  - In Spark 3.2, the unit-to-unit interval literals like `INTERVAL '1-1' YEAR TO MONTH` and the unit list interval literals like `INTERVAL '3' DAYS '1' HOUR` are converted to ANSI interval types: `YearMonthIntervalType` or `DayTimeIntervalType`. In Spark 3.1 and earlier, such interval literals are converted to `CalendarIntervalType`. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.interval.enabled` to `true`.

  - In Spark 3.2, the unit list interval literals can not mix year-month fields (YEAR and MONTH) and day-time fields (WEEK, DAY, ..., MICROSECOND). For example, `INTERVAL 1 month 1 hour` is invalid in Spark 3.2. In Spark 3.1 and earlier, there is no such limitation and the literal returns value of `CalendarIntervalType`. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.interval.enabled` to `true`.

  - In Spark 3.2, Spark supports `DayTimeIntervalType` and `YearMonthIntervalType` as inputs and outputs of `TRANSFORM` clause in Hive `SERDE` mode, the behavior is different between Hive `SERDE` mode and `ROW FORMAT DELIMITED` mode when these two types are used as inputs. In Hive `SERDE` mode, `DayTimeIntervalType` column is converted to `HiveIntervalDayTime`, its string format is `[-]?d h:m:s.n`, but in `ROW FORMAT DELIMITED` mode the format is `INTERVAL '[-]?d h:m:s.n' DAY TO TIME`. In Hive `SERDE` mode, `YearMonthIntervalType` column is converted to `HiveIntervalYearMonth`, its string format is `[-]?y-m`, but in `ROW FORMAT DELIMITED` mode the format is `INTERVAL '[-]?y-m' YEAR TO MONTH`.

  - In Spark 3.2, `hash(0) == hash(-0)` for floating point types. Previously, different values were generated.

  - In Spark 3.2, `CREATE TABLE AS SELECT` with non-empty `LOCATION` will throw `AnalysisException`. To restore the behavior before Spark 3.2, you can set `spark.sql.legacy.allowNonEmptyLocationInCTAS` to `true`.

  - In Spark 3.2, special datetime values such as `epoch`, `today`, `yesterday`, `tomorrow`, and `now` are supported in typed literals or in cast of foldable strings only, for instance, `select timestamp'now'` or `select cast('today' as date)`. In Spark 3.1 and 3.0, such special values are supported in any casts of strings to dates/timestamps. To keep these special values as dates/timestamps in Spark 3.1 and 3.0, you should replace them manually, e.g. `if (c in ('now', 'today'), current_date(), cast(c as date))`.

  - In Spark 3.2, `FloatType` is mapped to `FLOAT` in MySQL. Prior to this, it used to be mapped to `REAL`, which is by default a synonym to `DOUBLE PRECISION` in MySQL.

  - In Spark 3.2, the query executions triggered by `DataFrameWriter` are always named `command` when being sent to `QueryExecutionListener`. In Spark 3.1 and earlier, the name is one of `save`, `insertInto`, `saveAsTable`.

  - In Spark 3.2, `Dataset.unionByName` with `allowMissingColumns` set to true will add missing nested fields to the end of structs. In Spark 3.1, nested struct fields are sorted alphabetically.

  - In Spark 3.2, create/alter view will fail if the input query output columns contain auto-generated alias. This is necessary to make sure the query output column names are stable across different spark versions. To restore the behavior before Spark 3.2, set `spark.sql.legacy.allowAutoGeneratedAliasForView` to `true`.

  - In Spark 3.2, date +/- interval with only day-time fields such as `date '2011-11-11' + interval 12 hours` returns timestamp. In Spark 3.1 and earlier, the same expression returns date. To restore the behavior before Spark 3.2, you can use `cast` to convert timestamp as date.

## Upgrading from Spark SQL 3.0 to 3.1

  - In Spark 3.1, statistical aggregation function includes `std`, `stddev`, `stddev_samp`, `variance`, `var_samp`, `skewness`, `kurtosis`, `covar_samp`, `corr` will return `NULL` instead of `Double.NaN` when `DivideByZero` occurs during expression evaluation, for example, when `stddev_samp` applied on a single element set. In Spark version 3.0 and earlier, it will return `Double.NaN` in such case. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.statisticalAggregate` to `true`.

  - In Spark 3.1, grouping_id() returns long values. In Spark version 3.0 and earlier, this function returns int values. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.integerGroupingId` to `true`.

  - In Spark 3.1, SQL UI data adopts the `formatted` mode for the query plan explain results. To restore the behavior before Spark 3.1, you can set `spark.sql.ui.explainMode` to `extended`.

  - In Spark 3.1, `from_unixtime`, `unix_timestamp`,`to_unix_timestamp`, `to_timestamp` and `to_date` will fail if the specified datetime pattern is invalid. In Spark 3.0 or earlier, they result `NULL`.

  - In Spark 3.1, the Parquet, ORC, Avro and JSON datasources throw the exception `org.apache.spark.sql.AnalysisException: Found duplicate column(s) in the data schema` in read if they detect duplicate names in top-level columns as well in nested structures. The datasources take into account the SQL config `spark.sql.caseSensitive` while detecting column name duplicates.

  - In Spark 3.1, structs and maps are wrapped by the `{}` brackets in casting them to strings. For instance, the `show()` action and the `CAST` expression use such brackets. In Spark 3.0 and earlier, the `[]` brackets are used for the same purpose. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.castComplexTypesToString.enabled` to `true`.

  - In Spark 3.1, NULL elements of structures, arrays and maps are converted to "null" in casting them to strings. In Spark 3.0 or earlier, NULL elements are converted to empty strings. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.castComplexTypesToString.enabled` to `true`.

  - In Spark 3.1, when `spark.sql.ansi.enabled` is false, Spark always returns null if the sum of decimal type column overflows. In Spark 3.0 or earlier, in the case, the sum of decimal type column may return null or incorrect result, or even fails at runtime (depending on the actual query plan execution).

  - In Spark 3.1, `path` option cannot coexist when the following methods are called with path parameter(s): `DataFrameReader.load()`, `DataFrameWriter.save()`, `DataStreamReader.load()`, or `DataStreamWriter.start()`. In addition, `paths` option cannot coexist for `DataFrameReader.load()`. For example, `spark.read.format("csv").option("path", "/tmp").load("/tmp2")` or `spark.read.option("path", "/tmp").csv("/tmp2")` will throw `org.apache.spark.sql.AnalysisException`. In Spark version 3.0 and below, `path` option is overwritten if one path parameter is passed to above methods; `path` option is added to the overall paths if multiple path parameters are passed to `DataFrameReader.load()`. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.pathOptionBehavior.enabled` to `true`.

  - In Spark 3.1, `IllegalArgumentException` is returned for the incomplete interval literals, e.g. `INTERVAL '1'`, `INTERVAL '1 DAY 2'`, which are invalid. In Spark 3.0, these literals result in `NULL`s.

  - In Spark 3.1, we remove the built-in Hive 1.2. You need to migrate your custom SerDes to Hive 2.3. See [HIVE-15167](https://issues.apache.org/jira/browse/HIVE-15167) for more details.

  - In Spark 3.1, loading and saving of timestamps from/to parquet files fails if the timestamps are before 1900-01-01 00:00:00Z, and loaded (saved) as the INT96 type. In Spark 3.0, the actions don't fail but might lead to shifting of the input timestamps due to rebasing from/to Julian to/from Proleptic Gregorian calendar. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.parquet.int96RebaseModeInRead` or/and `spark.sql.legacy.parquet.int96RebaseModeInWrite` to `LEGACY`.

  - In Spark 3.1, the `schema_of_json` and `schema_of_csv` functions return the schema in the SQL format in which field names are quoted. In Spark 3.0, the function returns a catalog string without field quoting and in lower case.

  - In Spark 3.1, refreshing a table will trigger an uncache operation for all other caches that reference the table, even if the table itself is not cached. In Spark 3.0 the operation will only be triggered if the table itself is cached.

  - In Spark 3.1, creating or altering a permanent view will capture runtime SQL configs and store them as view properties. These configs will be applied during the parsing and analysis phases of the view resolution. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.useCurrentConfigsForView` to `true`.

  - In Spark 3.1, the temporary view will have same behaviors with the permanent view, i.e. capture and store runtime SQL configs, SQL text, catalog and namespace. The captured view properties will be applied during the parsing and analysis phases of the view resolution. To restore the behavior before Spark 3.1, you can set `spark.sql.legacy.storeAnalyzedPlanForView` to `true`.

  - In Spark 3.1, temporary view created via `CACHE TABLE ... AS SELECT` will also have the same behavior with permanent view. In particular, when the temporary view is dropped, Spark will invalidate all its cache dependents, as well as the cache for the temporary view itself. This is different from Spark 3.0 and below, which only does the latter. To restore the previous behavior, you can set `spark.sql.legacy.storeAnalyzedPlanForView` to `true`.

  - Since Spark 3.1, CHAR/CHARACTER and VARCHAR types are supported in the table schema. Table scan/insertion will respect the char/varchar semantic. If char/varchar is used in places other than table schema, an exception will be thrown (CAST is an exception that simply treats char/varchar as string like before). To restore the behavior before Spark 3.1, which treats them as STRING types and ignores a length parameter, e.g. `CHAR(4)`, you can set `spark.sql.legacy.charVarcharAsString` to `true`.

  - In Spark 3.1, `AnalysisException` is replaced by its sub-classes that are thrown for tables from Hive external catalog in the following situations:
    * `ALTER TABLE .. ADD PARTITION` throws `PartitionsAlreadyExistException` if new partition exists already
    * `ALTER TABLE .. DROP PARTITION` throws `NoSuchPartitionsException` for not existing partitions

## Upgrading from Spark SQL 3.0.1 to 3.0.2

  - In Spark 3.0.2, `AnalysisException` is replaced by its sub-classes that are thrown for tables from Hive external catalog in the following situations:
    * `ALTER TABLE .. ADD PARTITION` throws `PartitionsAlreadyExistException` if new partition exists already
    * `ALTER TABLE .. DROP PARTITION` throws `NoSuchPartitionsException` for not existing partitions

  - In Spark 3.0.2, `PARTITION(col=null)` is always parsed as a null literal in the partition spec. In Spark 3.0.1 or earlier, it is parsed as a string literal of its text representation, e.g., string "null", if the partition column is string type. To restore the legacy behavior, you can set `spark.sql.legacy.parseNullPartitionSpecAsStringLiteral` as true.

  - In Spark 3.0.2, the output schema of `SHOW DATABASES` becomes `namespace: string`. In Spark version 3.0.1 and earlier, the schema was `databaseName: string`. Since Spark 3.0.2, you can restore the old schema by setting `spark.sql.legacy.keepCommandOutputSchema` to `true`.

## Upgrading from Spark SQL 3.0 to 3.0.1

- In Spark 3.0, JSON datasource and JSON function `schema_of_json` infer TimestampType from string values if they match to the pattern defined by the JSON option `timestampFormat`. Since version 3.0.1, the timestamp type inference is disabled by default. Set the JSON option `inferTimestamp` to `true` to enable such type inference.

- In Spark 3.0, when casting string to integral types(tinyint, smallint, int and bigint), datetime types(date, timestamp and interval) and boolean type, the leading and trailing characters (<= ASCII 32) will be trimmed. For example, `cast('\b1\b' as int)` results `1`. Since Spark 3.0.1, only the leading and trailing whitespace ASCII characters will be trimmed. For example, `cast('\t1\t' as int)` results `1` but `cast('\b1\b' as int)` results `NULL`.

## Upgrading from Spark SQL 2.4 to 3.0

### Dataset/DataFrame APIs

  - In Spark 3.0, the Dataset and DataFrame API `unionAll` is no longer deprecated. It is an alias for `union`.

  - In Spark 2.4 and below, `Dataset.groupByKey` results to a grouped dataset with key attribute is wrongly named as "value", if the key is non-struct type, for example, int, string, array, etc. This is counterintuitive and makes the schema of aggregation queries unexpected. For example, the schema of `ds.groupByKey(...).count()` is `(value, count)`. Since Spark 3.0, we name the grouping attribute to "key". The old behavior is preserved under a newly added configuration `spark.sql.legacy.dataset.nameNonStructGroupingKeyAsValue` with a default value of `false`.

  - In Spark 3.0, the column metadata will always be propagated in the API `Column.name` and `Column.as`. In Spark version 2.4 and earlier, the metadata of `NamedExpression` is set as the `explicitMetadata` for the new column at the time the API is called, it won't change even if the underlying `NamedExpression` changes metadata. To restore the behavior before Spark 3.0, you can use the API `as(alias: String, metadata: Metadata)` with explicit metadata.

  - When turning a Dataset to another Dataset, Spark will up cast the fields in the original Dataset to the type of corresponding fields in the target DataSet. In version 2.4 and earlier, this up cast is not very strict, e.g. `Seq("str").toDS.as[Int]` fails, but `Seq("str").toDS.as[Boolean]` works and throw NPE during execution. In Spark 3.0, the up cast is stricter and turning String into something else is not allowed, i.e. `Seq("str").toDS.as[Boolean]` will fail during analysis. To restore the behavior before Spark 3.0, set `spark.sql.legacy.doLooseUpcast` to `true`.

### DDL Statements

  - In Spark 3.0, when inserting a value into a table column with a different data type, the type coercion is performed as per ANSI SQL standard. Certain unreasonable type conversions such as converting `string` to `int` and `double` to `boolean` are disallowed. A runtime exception is thrown if the value is out-of-range for the data type of the column. In Spark version 2.4 and below, type conversions during table insertion are allowed as long as they are valid `Cast`. When inserting an out-of-range value to an integral field, the low-order bits of the value is inserted(the same as Java/Scala numeric type casting). For example, if 257 is inserted to a field of byte type, the result is 1. The behavior is controlled by the option `spark.sql.storeAssignmentPolicy`, with a default value as "ANSI". Setting the option as "Legacy" restores the previous behavior.

  - The `ADD JAR` command previously returned a result set with the single value 0. It now returns an empty result set.

  - Spark 2.4 and below: the `SET` command works without any warnings even if the specified key is for `SparkConf` entries and it has no effect because the command does not update `SparkConf`, but the behavior might confuse users. In 3.0, the command fails if a `SparkConf` key is used. You can disable such a check by setting `spark.sql.legacy.setCommandRejectsSparkCoreConfs` to `false`.

  - Refreshing a cached table would trigger a table uncache operation and then a table cache (lazily) operation. In Spark version 2.4 and below, the cache name and storage level are not preserved before the uncache operation. Therefore, the cache name and storage level could be changed unexpectedly. In Spark 3.0, cache name and storage level are first preserved for cache recreation. It helps to maintain a consistent cache behavior upon table refreshing.

  - In Spark 3.0, the properties listing below become reserved; commands fail if you specify reserved properties in places like `CREATE DATABASE ... WITH DBPROPERTIES` and `ALTER TABLE ... SET TBLPROPERTIES`. You need their specific clauses to specify them, for example, `CREATE DATABASE test COMMENT 'any comment' LOCATION 'some path'`. You can set `spark.sql.legacy.notReserveProperties` to `true` to ignore the `ParseException`, in this case, these properties will be silently removed, for example: `SET DBPROPERTIES('location'='/tmp')` will have no effect. In Spark version 2.4 and below, these properties are neither reserved nor have side effects, for example, `SET DBPROPERTIES('location'='/tmp')` do not change the location of the database but only create a headless property just like `'a'='b'`.

    | Property (case sensitive) | Database Reserved | Table Reserved | Remarks |
    | ------------------------- | ----------------- | -------------- | ------- |
    | provider                 | no                | yes            | For tables, use the `USING` clause to specify it. Once set, it can't be changed. |
    | location                 | yes               | yes            | For databases and tables, use the `LOCATION` clause to specify it. |
    | owner                    | yes               | yes            | For databases and tables, it is determined by the user who runs spark and create the table. |


  - In Spark 3.0, you can use `ADD FILE` to add file directories as well. Earlier you could add only single files using this command. To restore the behavior of earlier versions, set `spark.sql.legacy.addSingleFileInAddFile` to `true`.

  - In Spark 3.0, `SHOW TBLPROPERTIES` throws `AnalysisException` if the table does not exist. In Spark version 2.4 and below, this scenario caused `NoSuchTableException`.

  - In Spark 3.0, `SHOW CREATE TABLE table_identifier` always returns Spark DDL, even when the given table is a Hive SerDe table. For generating Hive DDL, use `SHOW CREATE TABLE table_identifier AS SERDE` command instead.

  - In Spark 3.0, column of CHAR type is not allowed in non-Hive-Serde tables, and CREATE/ALTER TABLE commands will fail if CHAR type is detected. Please use STRING type instead. In Spark version 2.4 and below, CHAR type is treated as STRING type and the length parameter is simply ignored.

### UDFs and Built-in Functions

  - In Spark 3.0, the `date_add` and `date_sub` functions accepts only int, smallint, tinyint as the 2nd argument; fractional and non-literal strings are not valid anymore, for example: `date_add(cast('1964-05-23' as date), '12.34')` causes `AnalysisException`. Note that, string literals are still allowed, but Spark will throw `AnalysisException` if the string content is not a valid integer. In Spark version 2.4 and below, if the 2nd argument is fractional or string value, it is coerced to int value, and the result is a date value of `1964-06-04`.

  - In Spark 3.0, the function `percentile_approx` and its alias `approx_percentile` only accept integral value with range in `[1, 2147483647]` as its 3rd argument `accuracy`, fractional and string types are disallowed, for example, `percentile_approx(10.0, 0.2, 1.8D)` causes `AnalysisException`. In Spark version 2.4 and below, if `accuracy` is fractional or string value, it is coerced to an int value, `percentile_approx(10.0, 0.2, 1.8D)` is operated as `percentile_approx(10.0, 0.2, 1)` which results in `10.0`.

  - In Spark 3.0, an analysis exception is thrown when hash expressions are applied on elements of `MapType`. To restore the behavior before Spark 3.0, set `spark.sql.legacy.allowHashOnMapType` to `true`.

  - In Spark 3.0, when the `array`/`map` function is called without any parameters, it returns an empty collection with `NullType` as element type. In Spark version 2.4 and below, it returns an empty collection with `StringType` as element type. To restore the behavior before Spark 3.0, you can set `spark.sql.legacy.createEmptyCollectionUsingStringType` to `true`.

  - In Spark 3.0, the `from_json` functions supports two modes - `PERMISSIVE` and `FAILFAST`. The modes can be set via the `mode` option. The default mode became `PERMISSIVE`. In previous versions, behavior of `from_json` did not conform to either `PERMISSIVE` nor `FAILFAST`, especially in processing of malformed JSON records. For example, the JSON string `{"a" 1}` with the schema `a INT` is converted to `null` by previous versions but Spark 3.0 converts it to `Row(null)`.

  - In Spark version 2.4 and below, you can create map values with map type key via built-in function such as `CreateMap`, `MapFromArrays`, etc. In Spark 3.0, it's not allowed to create map values with map type key with these built-in functions. Users can use `map_entries` function to convert map to array<struct<key, value>> as a workaround. In addition, users can still read map values with map type key from data source or Java/Scala collections, though it is discouraged.

  - In Spark version 2.4 and below, you can create a map with duplicated keys via built-in functions like `CreateMap`, `StringToMap`, etc. The behavior of map with duplicated keys is undefined, for example, map look up respects the duplicated key appears first, `Dataset.collect` only keeps the duplicated key appears last, `MapKeys` returns duplicated keys, etc. In Spark 3.0, Spark throws `RuntimeException` when duplicated keys are found. You can set `spark.sql.mapKeyDedupPolicy` to `LAST_WIN` to deduplicate map keys with last wins policy. Users may still read map values with duplicated keys from data sources which do not enforce it (for example, Parquet), the behavior is undefined.

  - In Spark 3.0, using `org.apache.spark.sql.functions.udf(AnyRef, DataType)` is not allowed by default. Remove the return type parameter to automatically switch to typed Scala udf is recommended, or set `spark.sql.legacy.allowUntypedScalaUDF` to true to keep using it. In Spark version 2.4 and below, if `org.apache.spark.sql.functions.udf(AnyRef, DataType)` gets a Scala closure with primitive-type argument, the returned UDF returns null if the input values is null. However, in Spark 3.0, the UDF returns the default value of the Java type if the input value is null. For example, `val f = udf((x: Int) => x, IntegerType)`, `f($"x")` returns null in Spark 2.4 and below if column `x` is null, and return 0 in Spark 3.0. This behavior change is introduced because Spark 3.0 is built with Scala 2.12 by default.

  - In Spark 3.0, a higher-order function `exists` follows the three-valued boolean logic, that is, if the `predicate` returns any `null`s and no `true` is obtained, then `exists` returns `null` instead of `false`. For example, `exists(array(1, null, 3), x -> x % 2 == 0)` is `null`. The previous behavior can be restored by setting `spark.sql.legacy.followThreeValuedLogicInArrayExists` to `false`.

  - In Spark 3.0, the `add_months` function does not adjust the resulting date to a last day of month if the original date is a last day of months. For example, `select add_months(DATE'2019-02-28', 1)` results `2019-03-28`. In Spark version 2.4 and below, the resulting date is adjusted when the original date is a last day of months. For example, adding a month to `2019-02-28` results in `2019-03-31`.

  - In Spark version 2.4 and below, the `current_timestamp` function returns a timestamp with millisecond resolution only. In Spark 3.0, the function can return the result with microsecond resolution if the underlying clock available on the system offers such resolution.

  - In Spark 3.0, a 0-argument Java UDF is executed in the executor side identically with other UDFs. In Spark version 2.4 and below, the 0-argument Java UDF alone was executed in the driver side, and the result was propagated to executors, which might be more performant in some cases but caused inconsistency with a correctness issue in some cases.

  - The result of `java.lang.Math`'s `log`, `log1p`, `exp`, `expm1`, and `pow` may vary across platforms. In Spark 3.0, the result of the equivalent SQL functions (including related SQL functions like `LOG10`) return values consistent with `java.lang.StrictMath`. In virtually all cases this makes no difference in the return value, and the difference is very small, but may not exactly match `java.lang.Math` on x86 platforms in cases like, for example, `log(3.0)`, whose value varies between `Math.log()` and `StrictMath.log()`.

  - In Spark 3.0, the `cast` function processes string literals such as 'Infinity', '+Infinity', '-Infinity', 'NaN', 'Inf', '+Inf', '-Inf' in a case-insensitive manner when casting the literals to `Double` or `Float` type to ensure greater compatibility with other database systems. This behavior change is illustrated in the table below:

    | Operation | Result before Spark 3.0 | Result in Spark 3.0 |
    | --------- | ----------------------- | ------------------- |
    | CAST('infinity' AS DOUBLE) | NULL | Double.PositiveInfinity |
    | CAST('+infinity' AS DOUBLE) | NULL | Double.PositiveInfinity |
    | CAST('inf' AS DOUBLE) | NULL | Double.PositiveInfinity |
    | CAST('inf' AS DOUBLE) | NULL | Double.PositiveInfinity |
    | CAST('-infinity' AS DOUBLE) | NULL | Double.NegativeInfinity |
    | CAST('-inf' AS DOUBLE) | NULL | Double.NegativeInfinity |
    | CAST('infinity' AS FLOAT) | NULL | Float.PositiveInfinity |
    | CAST('+infinity' AS FLOAT) | NULL | Float.PositiveInfinity |
    | CAST('inf' AS FLOAT) | NULL | Float.PositiveInfinity |
    | CAST('+inf' AS FLOAT) | NULL | Float.PositiveInfinity |
    | CAST('-infinity' AS FLOAT) | NULL | Float.NegativeInfinity |
    | CAST('-inf' AS FLOAT) | NULL | Float.NegativeInfinity |
    | CAST('nan' AS DOUBLE) | NULL | Double.NaN |
    | CAST('nan' AS FLOAT) | NULL | Float.NaN |

  - In Spark 3.0, when casting interval values to string type, there is no "interval" prefix, for example, `1 days 2 hours`. In Spark version 2.4 and below, the string contains the "interval" prefix like `interval 1 days 2 hours`.

  - In Spark 3.0, when casting string value to integral types(tinyint, smallint, int and bigint), datetime types(date, timestamp and interval) and boolean type, the leading and trailing whitespaces (<= ASCII 32) will be trimmed before converted to these type values, for example, `cast(' 1\t' as int)` results `1`, `cast(' 1\t' as boolean)` results `true`, `cast('2019-10-10\t as date)` results the date value `2019-10-10`. In Spark version 2.4 and below, when casting string to integrals and booleans, it does not trim the whitespaces from both ends; the foregoing results is `null`, while to datetimes, only the trailing spaces (= ASCII 32) are removed.

### Query Engine

  - In Spark version 2.4 and below, SQL queries such as `FROM <table>` or `FROM <table> UNION ALL FROM <table>` are supported by accident. In hive-style `FROM <table> SELECT <expr>`, the `SELECT` clause is not negligible. Neither Hive nor Presto support this syntax. These queries are treated as invalid in Spark 3.0.

  - In Spark 3.0, the interval literal syntax does not allow multiple from-to units anymore. For example, `SELECT INTERVAL '1-1' YEAR TO MONTH '2-2' YEAR TO MONTH'` throws parser exception.

  - In Spark 3.0, numbers written in scientific notation(for example, `1E2`) would be parsed as Double. In Spark version 2.4 and below, they're parsed as Decimal. To restore the behavior before Spark 3.0, you can set `spark.sql.legacy.exponentLiteralAsDecimal.enabled` to `true`.

  - In Spark 3.0, day-time interval strings are converted to intervals with respect to the `from` and `to` bounds. If an input string does not match to the pattern defined by specified bounds, the `ParseException` exception is thrown. For example, `interval '2 10:20' hour to minute` raises the exception because the expected format is `[+|-]h[h]:[m]m`. In Spark version 2.4, the `from` bound was not taken into account, and the `to` bound was used to truncate the resulted interval. For instance, the day-time interval string from the showed example is converted to `interval 10 hours 20 minutes`. To restore the behavior before Spark 3.0, you can set `spark.sql.legacy.fromDayTimeString.enabled` to `true`.

  - In Spark 3.0, negative scale of decimal is not allowed by default, for example, data type of literal like `1E10BD` is `DecimalType(11, 0)`. In Spark version 2.4 and below, it was `DecimalType(2, -9)`. To restore the behavior before Spark 3.0, you can set `spark.sql.legacy.allowNegativeScaleOfDecimal` to `true`.

  - In Spark 3.0, the unary arithmetic operator plus(`+`) only accepts string, numeric and interval type values as inputs. Besides, `+` with an integral string representation is coerced to a double value, for example, `+'1'` returns `1.0`. In Spark version 2.4 and below, this operator is ignored. There is no type checking for it, thus, all type values with a `+` prefix are valid, for example, `+ array(1, 2)` is valid and results `[1, 2]`. Besides, there is no type coercion for it at all, for example, in Spark 2.4, the result of `+'1'` is string `1`.

  - In Spark 3.0, Dataset query fails if it contains ambiguous column reference that is caused by self join. A typical example: `val df1 = ...; val df2 = df1.filter(...);`, then `df1.join(df2, df1("a") > df2("a"))` returns an empty result which is quite confusing. This is because Spark cannot resolve Dataset column references that point to tables being self joined, and `df1("a")` is exactly the same as `df2("a")` in Spark. To restore the behavior before Spark 3.0, you can set `spark.sql.analyzer.failAmbiguousSelfJoin` to `false`.

  - In Spark 3.0, `spark.sql.legacy.ctePrecedencePolicy` is introduced to control the behavior for name conflicting in the nested WITH clause. By default value `EXCEPTION`, Spark throws an AnalysisException, it forces users to choose the specific substitution order they wanted. If set to `CORRECTED` (which is recommended), inner CTE definitions take precedence over outer definitions. For example, set the config to `false`, `WITH t AS (SELECT 1), t2 AS (WITH t AS (SELECT 2) SELECT * FROM t) SELECT * FROM t2` returns `2`, while setting it to `LEGACY`, the result is `1` which is the behavior in version 2.4 and below.

  - In Spark 3.0, configuration `spark.sql.crossJoin.enabled` become internal configuration, and is true by default, so by default spark won't raise exception on sql with implicit cross join.

  - In Spark version 2.4 and below, float/double -0.0 is semantically equal to 0.0, but -0.0 and 0.0 are considered as different values when used in aggregate grouping keys, window partition keys, and join keys. In Spark 3.0, this bug is fixed. For example, `Seq(-0.0, 0.0).toDF("d").groupBy("d").count()` returns `[(0.0, 2)]` in Spark 3.0, and `[(0.0, 1), (-0.0, 1)]` in Spark 2.4 and below.

  - In Spark version 2.4 and below, invalid time zone ids are silently ignored and replaced by GMT time zone, for example, in the from_utc_timestamp function. In Spark 3.0, such time zone ids are rejected, and Spark throws `java.time.DateTimeException`.

  - In Spark 3.0, Proleptic Gregorian calendar is used in parsing, formatting, and converting dates and timestamps as well as in extracting sub-components like years, days and so on. Spark 3.0 uses Java 8 API classes from the `java.time` packages that are based on [ISO chronology](https://docs.oracle.com/javase/8/docs/api/java/time/chrono/IsoChronology.html). In Spark version 2.4 and below, those operations are performed using the hybrid calendar ([Julian + Gregorian](https://docs.oracle.com/javase/7/docs/api/java/util/GregorianCalendar.html). The changes impact on the results for dates before October 15, 1582 (Gregorian) and affect on the following Spark 3.0 API:

    * Parsing/formatting of timestamp/date strings. This effects on CSV/JSON datasources and on the `unix_timestamp`, `date_format`, `to_unix_timestamp`, `from_unixtime`, `to_date`, `to_timestamp` functions when patterns specified by users is used for parsing and formatting. In Spark 3.0, we define our own pattern strings in [Datetime Patterns for Formatting and Parsing](sql-ref-datetime-pattern.html),
     which is implemented via [DateTimeFormatter](https://docs.oracle.com/javase/8/docs/api/java/time/format/DateTimeFormatter.html) under the hood. New implementation performs strict checking of its input. For example, the `2015-07-22 10:00:00` timestamp cannot be parse if pattern is `yyyy-MM-dd` because the parser does not consume whole input. Another example is the `31/01/2015 00:00` input cannot be parsed by the `dd/MM/yyyy hh:mm` pattern because `hh` supposes hours in the range `1-12`. In Spark version 2.4 and below, `java.text.SimpleDateFormat` is used for timestamp/date string conversions, and the supported patterns are described in [SimpleDateFormat](https://docs.oracle.com/javase/7/docs/api/java/text/SimpleDateFormat.html). The old behavior can be restored by setting `spark.sql.legacy.timeParserPolicy` to `LEGACY`.

    * The `weekofyear`, `weekday`, `dayofweek`, `date_trunc`, `from_utc_timestamp`, `to_utc_timestamp`, and `unix_timestamp` functions use java.time API for calculation week number of year, day number of week as well for conversion from/to TimestampType values in UTC time zone.

    * The JDBC options `lowerBound` and `upperBound` are converted to TimestampType/DateType values in the same way as casting strings to TimestampType/DateType values. The conversion is based on Proleptic Gregorian calendar, and time zone defined by the SQL config `spark.sql.session.timeZone`. In Spark version 2.4 and below, the conversion is based on the hybrid calendar (Julian + Gregorian) and on default system time zone.

    * Formatting `TIMESTAMP` and `DATE` literals.

    * Creating typed `TIMESTAMP` and `DATE` literals from strings. In Spark 3.0, string conversion to typed `TIMESTAMP`/`DATE` literals is performed via casting to `TIMESTAMP`/`DATE` values. For example, `TIMESTAMP '2019-12-23 12:59:30'` is semantically equal to `CAST('2019-12-23 12:59:30' AS TIMESTAMP)`. When the input string does not contain information about time zone, the time zone from the SQL config `spark.sql.session.timeZone` is used in that case. In Spark version 2.4 and below, the conversion is based on JVM system time zone. The different sources of the default time zone may change the behavior of typed `TIMESTAMP` and `DATE` literals.

  - In Spark 3.0, `TIMESTAMP` literals are converted to strings using the SQL config `spark.sql.session.timeZone`. In Spark version 2.4 and below, the conversion uses the default time zone of the Java virtual machine.

  - In Spark 3.0, Spark casts `String` to `Date/Timestamp` in binary comparisons with dates/timestamps. The previous behavior of casting `Date/Timestamp` to `String` can be restored by setting `spark.sql.legacy.typeCoercion.datetimeToString.enabled` to `true`.

  - In Spark 3.0, special values are supported in conversion from strings to dates and timestamps. Those values are simply notational shorthands that are converted to ordinary date or timestamp values when read. The following string values are supported for dates:
    * `epoch [zoneId]` - 1970-01-01
    * `today [zoneId]` - the current date in the time zone specified by `spark.sql.session.timeZone`
    * `yesterday [zoneId]` - the current date - 1
    * `tomorrow [zoneId]` - the current date + 1
    * `now` - the date of running the current query. It has the same notion as today

    For example `SELECT date 'tomorrow' - date 'yesterday';` should output `2`. Here are special timestamp values:
    * `epoch [zoneId]` - 1970-01-01 00:00:00+00 (Unix system time zero)
    * `today [zoneId]` - midnight today
    * `yesterday [zoneId]` - midnight yesterday
    * `tomorrow [zoneId]` - midnight tomorrow
    * `now` - current query start time

    For example `SELECT timestamp 'tomorrow';`.

  - Since Spark 3.0, when using `EXTRACT` expression to extract the second field from date/timestamp values, the result will be a `DecimalType(8, 6)` value with 2 digits for second part, and 6 digits for the fractional part with microsecond precision. e.g. `extract(second from to_timestamp('2019-09-20 10:10:10.1'))` results `10.100000`.  In Spark version 2.4 and earlier, it returns an `IntegerType` value and the result for the former example is `10`.

  - In Spark 3.0, datetime pattern letter `F` is **aligned day of week in month** that represents the concept of the count of days within the period of a week where the weeks are aligned to the start of the month. In Spark version 2.4 and earlier, it is **week of month** that represents the concept of the count of weeks within the month where weeks start on a fixed day-of-week, e.g. `2020-07-30` is 30 days (4 weeks and 2 days) after the first day of the month, so `date_format(date '2020-07-30', 'F')` returns 2 in Spark 3.0, but as a week count in Spark 2.x, it returns 5 because it locates in the 5th week of July 2020, where week one is 2020-07-01 to 07-04.

  - In Spark 3.0, Spark will try to use built-in data source writer instead of Hive serde in `CTAS`. This behavior is effective only if `spark.sql.hive.convertMetastoreParquet` or `spark.sql.hive.convertMetastoreOrc` is enabled respectively for Parquet and ORC formats. To restore the behavior before Spark 3.0, you can set `spark.sql.hive.convertMetastoreCtas` to `false`.

  - In Spark 3.0, Spark will try to use built-in data source writer instead of Hive serde to process inserting into partitioned ORC/Parquet tables created by using the HiveSQL syntax. This behavior is effective only if `spark.sql.hive.convertMetastoreParquet` or `spark.sql.hive.convertMetastoreOrc` is enabled respectively for Parquet and ORC formats. To restore the behavior before Spark 3.0, you can set `spark.sql.hive.convertInsertingPartitionedTable` to `false`.

### Data Sources

  - In Spark version 2.4 and below, when reading a Hive SerDe table with Spark native data sources(parquet/orc), Spark infers the actual file schema and update the table schema in metastore. In Spark 3.0, Spark doesn't infer the schema anymore. This should not cause any problems to end users, but if it does, set `spark.sql.hive.caseSensitiveInferenceMode` to `INFER_AND_SAVE`.

  - In Spark version 2.4 and below, partition column value is converted as null if it can't be casted to corresponding user provided schema. In 3.0, partition column value is validated with user provided schema. An exception is thrown if the validation fails. You can disable such validation by setting  `spark.sql.sources.validatePartitionColumns` to `false`.

  - In Spark 3.0, if files or subdirectories disappear during recursive directory listing (that is, they appear in an intermediate listing but then cannot be read or listed during later phases of the recursive directory listing, due to either concurrent file deletions or object store consistency issues) then the listing will fail with an exception unless `spark.sql.files.ignoreMissingFiles` is `true` (default `false`). In previous versions, these missing files or subdirectories would be ignored. Note that this change of behavior only applies during initial table file listing (or during `REFRESH TABLE`), not during query execution: the net change is that `spark.sql.files.ignoreMissingFiles` is now obeyed during table file listing / query planning, not only at query execution time.

  - In Spark version 2.4 and below, the parser of JSON data source treats empty strings as null for some data types such as `IntegerType`. For `FloatType`, `DoubleType`, `DateType` and `TimestampType`, it fails on empty strings and throws exceptions. Spark 3.0 disallows empty strings and will throw an exception for data types except for `StringType` and `BinaryType`. The previous behavior of allowing an empty string can be restored by setting `spark.sql.legacy.json.allowEmptyString.enabled` to `true`.

  - In Spark version 2.4 and below, JSON datasource and JSON functions like `from_json` convert a bad JSON record to a row with all `null`s in the PERMISSIVE mode when specified schema is `StructType`. In Spark 3.0, the returned row can contain non-`null` fields if some of JSON column values were parsed and converted to desired types successfully.

  - In Spark 3.0, JSON datasource and JSON function `schema_of_json` infer TimestampType from string values if they match to the pattern defined by the JSON option `timestampFormat`. Set JSON option `inferTimestamp` to `false` to disable such type inference.

  - In Spark version 2.4 and below, CSV datasource converts a malformed CSV string to a row with all `null`s in the PERMISSIVE mode. In Spark 3.0, the returned row can contain non-`null` fields if some of CSV column values were parsed and converted to desired types successfully.

  - In Spark 3.0, when Avro files are written with user provided schema, the fields are matched by field names between catalyst schema and Avro schema instead of positions.

  - In Spark 3.0, when Avro files are written with user provided non-nullable schema, even the catalyst schema is nullable, Spark is still able to write the files. However, Spark throws runtime NullPointerException if any of the records contains null.

  - In Spark version 2.4 and below, CSV datasource can detect encoding of input files automatically when the files have BOM at the beginning. For instance, CSV datasource can recognize UTF-8, UTF-16BE, UTF-16LE, UTF-32BE and UTF-32LE in the multi-line mode (the CSV option `multiLine` is set to `true`). In Spark 3.0, CSV datasource reads input files in encoding specified via the CSV option `encoding` which has the default value of UTF-8. In this way, if file encoding doesn't match to the encoding specified via the CSV option, Spark loads the file incorrectly. To solve the issue, users should either set correct encoding via the CSV option `encoding` or set the option to `null` which fallbacks to encoding auto-detection as in Spark versions before 3.0.

### Others

  - In Spark version 2.4, when a Spark session is created via `cloneSession()`, the newly created Spark session inherits its configuration from its parent `SparkContext` even though the same configuration may exist with a different value in its parent Spark session. In Spark 3.0, the configurations of a parent `SparkSession` have a higher precedence over the parent `SparkContext`. You can restore the old behavior by setting `spark.sql.legacy.sessionInitWithConfigDefaults` to `true`.

  - In Spark 3.0, if `hive.default.fileformat` is not found in `Spark SQL configuration` then it falls back to the `hive-site.xml` file present in the `Hadoop configuration` of `SparkContext`.

  - In Spark 3.0, we pad decimal numbers with trailing zeros to the scale of the column for `spark-sql` interface, for example:

    | Query | Spark 2.4 | Spark 3.0 |
    | ----- | --------- | --------- |
    |`SELECT CAST(1 AS decimal(38, 18));` | 1 | 1.000000000000000000 |

  - In Spark 3.0, we upgraded the built-in Hive from 1.2 to 2.3 and it brings following impacts:

    * You may need to set `spark.sql.hive.metastore.version` and `spark.sql.hive.metastore.jars` according to the version of the Hive metastore you want to connect to. For example: set `spark.sql.hive.metastore.version` to `1.2.1` and `spark.sql.hive.metastore.jars` to `maven` if your Hive metastore version is 1.2.1.

    * You need to migrate your custom SerDes to Hive 2.3 or build your own Spark with `hive-1.2` profile. See [HIVE-15167](https://issues.apache.org/jira/browse/HIVE-15167) for more details.

    * The decimal string representation can be different between Hive 1.2 and Hive 2.3 when using `TRANSFORM` operator in SQL for script transformation, which depends on hive's behavior. In Hive 1.2, the string representation omits trailing zeroes. But in Hive 2.3, it is always padded to 18 digits with trailing zeroes if necessary.

## Upgrading from Spark SQL 2.4.7 to 2.4.8

  - In Spark 2.4.8, `AnalysisException` is replaced by its sub-classes that are thrown for tables from Hive external catalog in the following situations:
    * `ALTER TABLE .. ADD PARTITION` throws `PartitionsAlreadyExistException` if new partition exists already
    * `ALTER TABLE .. DROP PARTITION` throws `NoSuchPartitionsException` for not existing partitions

## Upgrading from Spark SQL 2.4.5 to 2.4.6

  - In Spark 2.4.6, the `RESET` command does not reset the static SQL configuration values to the default. It only clears the runtime SQL configuration values.

## Upgrading from Spark SQL 2.4.4 to 2.4.5

  - Since Spark 2.4.5, `TRUNCATE TABLE` command tries to set back original permission and ACLs during re-creating the table/partition paths. To restore the behaviour of earlier versions, set `spark.sql.truncateTable.ignorePermissionAcl.enabled` to `true`.

  - Since Spark 2.4.5, `spark.sql.legacy.mssqlserver.numericMapping.enabled` configuration is added in order to support the legacy MsSQLServer dialect mapping behavior using IntegerType and DoubleType for SMALLINT and REAL JDBC types, respectively. To restore the behaviour of 2.4.3 and earlier versions, set `spark.sql.legacy.mssqlserver.numericMapping.enabled` to `true`.

## Upgrading from Spark SQL 2.4.3 to 2.4.4

  - Since Spark 2.4.4, according to [MsSqlServer Guide](https://docs.microsoft.com/en-us/sql/connect/jdbc/using-basic-data-types?view=sql-server-2017), MsSQLServer JDBC Dialect uses ShortType and FloatType for SMALLINT and REAL, respectively. Previously, IntegerType and DoubleType is used.

## Upgrading from Spark SQL 2.4 to 2.4.1

  - The value of `spark.executor.heartbeatInterval`, when specified without units like "30" rather than "30s", was
    inconsistently interpreted as both seconds and milliseconds in Spark 2.4.0 in different parts of the code.
    Unitless values are now consistently interpreted as milliseconds. Applications that set values like "30"
    need to specify a value with units like "30s" now, to avoid being interpreted as milliseconds; otherwise,
    the extremely short interval that results will likely cause applications to fail.

## Upgrading from Spark SQL 2.3 to 2.4

  - In Spark version 2.3 and earlier, the second parameter to array_contains function is implicitly promoted to the element type of first array type parameter. This type promotion can be lossy and may cause `array_contains` function to return wrong result. This problem has been addressed in 2.4 by employing a safer type promotion mechanism. This can cause some change in behavior and are illustrated in the table below.
    <table>
        <thead>
          <tr>
            <th>
              <b>Query</b>
            </th>
            <th>
              <b>Spark 2.3 or Prior</b>
            </th>
            <th>
              <b>Spark 2.4</b>
            </th>
            <th>
              <b>Remarks</b>
            </th>
          </tr>
        </thead>
        <tr>
          <td>
            <code>SELECT array_contains(array(1), 1.34D);</code>
          </td>
          <td>
            <code>true</code>
          </td>
          <td>
            <code>false</code>
          </td>
          <td>
            In Spark 2.4, left and right parameters are promoted to array type of double type and double type respectively.
          </td>
        </tr>
        <tr>
          <td>
            <code>SELECT array_contains(array(1), '1');</code>
          </td>
          <td>
            <code>true</code>
          </td>
          <td>
            <code>AnalysisException</code> is thrown.
          </td>
          <td>
            Explicit cast can be used in arguments to avoid the exception. In Spark 2.4, <code>AnalysisException</code> is thrown since integer type can not be promoted to string type in a loss-less manner.
          </td>
        </tr>
        <tr>
          <td>
            <code>SELECT array_contains(array(1), 'anystring');</code>
          </td>
          <td>
            <code>null</code>
          </td>
          <td>
            <code>AnalysisException</code> is thrown.
          </td>
          <td>
            Explicit cast can be used in arguments to avoid the exception. In Spark 2.4, <code>AnalysisException</code> is thrown since integer type can not be promoted to string type in a loss-less manner.
          </td>
        </tr>
    </table>

  - Since Spark 2.4, when there is a struct field in front of the IN operator before a subquery, the inner query must contain a struct field as well. In previous versions, instead, the fields of the struct were compared to the output of the inner query. For example, if `a` is a `struct(a string, b int)`, in Spark 2.4 `a in (select (1 as a, 'a' as b) from range(1))` is a valid query, while `a in (select 1, 'a' from range(1))` is not. In previous version it was the opposite.

  - In versions 2.2.1+ and 2.3, if `spark.sql.caseSensitive` is set to true, then the `CURRENT_DATE` and `CURRENT_TIMESTAMP` functions incorrectly became case-sensitive and would resolve to columns (unless typed in lower case). In Spark 2.4 this has been fixed and the functions are no longer case-sensitive.

  - Since Spark 2.4, Spark will evaluate the set operations referenced in a query by following a precedence rule as per the SQL standard. If the order is not specified by parentheses, set operations are performed from left to right with the exception that all INTERSECT operations are performed before any UNION, EXCEPT or MINUS operations. The old behaviour of giving equal precedence to all the set operations are preserved under a newly added configuration `spark.sql.legacy.setopsPrecedence.enabled` with a default value of `false`. When this property is set to `true`, spark will evaluate the set operators from left to right as they appear in the query given no explicit ordering is enforced by usage of parenthesis.

  - Since Spark 2.4, Spark will display table description column Last Access value as UNKNOWN when the value was Jan 01 1970.

  - Since Spark 2.4, Spark maximizes the usage of a vectorized ORC reader for ORC files by default. To do that, `spark.sql.orc.impl` and `spark.sql.orc.filterPushdown` change their default values to `native` and `true` respectively. ORC files created by native ORC writer cannot be read by some old Apache Hive releases. Use `spark.sql.orc.impl=hive` to create the files shared with Hive 2.1.1 and older.

  - Since Spark 2.4, writing an empty dataframe to a directory launches at least one write task, even if physically the dataframe has no partition. This introduces a small behavior change that for self-describing file formats like Parquet and Orc, Spark creates a metadata-only file in the target directory when writing a 0-partition dataframe, so that schema inference can still work if users read that directory later. The new behavior is more reasonable and more consistent regarding writing empty dataframe.

  - Since Spark 2.4, expression IDs in UDF arguments do not appear in column names. For example, a column name in Spark 2.4 is not `UDF:f(col0 AS colA#28)` but ``UDF:f(col0 AS `colA`)``.

  - Since Spark 2.4, writing a dataframe with an empty or nested empty schema using any file formats (parquet, orc, json, text, csv etc.) is not allowed. An exception is thrown when attempting to write dataframes with empty schema.

  - Since Spark 2.4, Spark compares a DATE type with a TIMESTAMP type after promotes both sides to TIMESTAMP. To set `false` to `spark.sql.legacy.compareDateTimestampInTimestamp` restores the previous behavior. This option will be removed in Spark 3.0.

  - Since Spark 2.4, creating a managed table with nonempty location is not allowed. An exception is thrown when attempting to create a managed table with nonempty location. To set `true` to `spark.sql.legacy.allowCreatingManagedTableUsingNonemptyLocation` restores the previous behavior. This option will be removed in Spark 3.0.

  - Since Spark 2.4, renaming a managed table to existing location is not allowed. An exception is thrown when attempting to rename a managed table to existing location.

  - Since Spark 2.4, the type coercion rules can automatically promote the argument types of the variadic SQL functions (e.g., IN/COALESCE) to the widest common type, no matter how the input arguments order. In prior Spark versions, the promotion could fail in some specific orders (e.g., TimestampType, IntegerType and StringType) and throw an exception.

  - Since Spark 2.4, Spark has enabled non-cascading SQL cache invalidation in addition to the traditional cache invalidation mechanism. The non-cascading cache invalidation mechanism allows users to remove a cache without impacting its dependent caches. This new cache invalidation mechanism is used in scenarios where the data of the cache to be removed is still valid, e.g., calling unpersist() on a Dataset, or dropping a temporary view. This allows users to free up memory and keep the desired caches valid at the same time.

  - In version 2.3 and earlier, Spark converts Parquet Hive tables by default but ignores table properties like `TBLPROPERTIES (parquet.compression 'NONE')`. This happens for ORC Hive table properties like `TBLPROPERTIES (orc.compress 'NONE')` in case of `spark.sql.hive.convertMetastoreOrc=true`, too. Since Spark 2.4, Spark respects Parquet/ORC specific table properties while converting Parquet/ORC Hive tables. As an example, `CREATE TABLE t(id int) STORED AS PARQUET TBLPROPERTIES (parquet.compression 'NONE')` would generate Snappy parquet files during insertion in Spark 2.3, and in Spark 2.4, the result would be uncompressed parquet files.

  - Since Spark 2.0, Spark converts Parquet Hive tables by default for better performance. Since Spark 2.4, Spark converts ORC Hive tables by default, too. It means Spark uses its own ORC support by default instead of Hive SerDe. As an example, `CREATE TABLE t(id int) STORED AS ORC` would be handled with Hive SerDe in Spark 2.3, and in Spark 2.4, it would be converted into Spark's ORC data source table and ORC vectorization would be applied. To set `false` to `spark.sql.hive.convertMetastoreOrc` restores the previous behavior.

  - In version 2.3 and earlier, CSV rows are considered as malformed if at least one column value in the row is malformed. CSV parser dropped such rows in the DROPMALFORMED mode or outputs an error in the FAILFAST mode. Since Spark 2.4, CSV row is considered as malformed only when it contains malformed column values requested from CSV datasource, other values can be ignored. As an example, CSV file contains the "id,name" header and one row "1234". In Spark 2.4, selection of the id column consists of a row with one column value 1234 but in Spark 2.3 and earlier it is empty in the DROPMALFORMED mode. To restore the previous behavior, set `spark.sql.csv.parser.columnPruning.enabled` to `false`.

  - Since Spark 2.4, File listing for compute statistics is done in parallel by default. This can be disabled by setting `spark.sql.statistics.parallelFileListingInStatsComputation.enabled` to `False`.

  - Since Spark 2.4, Metadata files (e.g. Parquet summary files) and temporary files are not counted as data files when calculating table size during Statistics computation.

  - Since Spark 2.4, empty strings are saved as quoted empty strings `""`. In version 2.3 and earlier, empty strings are equal to `null` values and do not reflect to any characters in saved CSV files. For example, the row of `"a", null, "", 1` was written as `a,,,1`. Since Spark 2.4, the same row is saved as `a,,"",1`. To restore the previous behavior, set the CSV option `emptyValue` to empty (not quoted) string.

  - Since Spark 2.4, The LOAD DATA command supports wildcard `?` and `*`, which match any one character, and zero or more characters, respectively. Example: `LOAD DATA INPATH '/tmp/folder*/'` or `LOAD DATA INPATH '/tmp/part-?'`. Special Characters like `space` also now work in paths. Example: `LOAD DATA INPATH '/tmp/folder name/'`.

  - In Spark version 2.3 and earlier, HAVING without GROUP BY is treated as WHERE. This means, `SELECT 1 FROM range(10) HAVING true` is executed as `SELECT 1 FROM range(10) WHERE true`  and returns 10 rows. This violates SQL standard, and has been fixed in Spark 2.4. Since Spark 2.4, HAVING without GROUP BY is treated as a global aggregate, which means `SELECT 1 FROM range(10) HAVING true` will return only one row. To restore the previous behavior, set `spark.sql.legacy.parser.havingWithoutGroupByAsWhere` to `true`.

  - In version 2.3 and earlier, when reading from a Parquet data source table, Spark always returns null for any column whose column names in Hive metastore schema and Parquet schema are in different letter cases, no matter whether `spark.sql.caseSensitive` is set to `true` or `false`. Since 2.4, when `spark.sql.caseSensitive` is set to `false`, Spark does case insensitive column name resolution between Hive metastore schema and Parquet schema, so even column names are in different letter cases, Spark returns corresponding column values. An exception is thrown if there is ambiguity, i.e. more than one Parquet column is matched. This change also applies to Parquet Hive tables when `spark.sql.hive.convertMetastoreParquet` is set to `true`.

## Upgrading from Spark SQL 2.2 to 2.3

  - Since Spark 2.3, the queries from raw JSON/CSV files are disallowed when the referenced columns only include the internal corrupt record column (named `_corrupt_record` by default). For example, `spark.read.schema(schema).json(file).filter($"_corrupt_record".isNotNull).count()` and `spark.read.schema(schema).json(file).select("_corrupt_record").show()`. Instead, you can cache or save the parsed results and then send the same query. For example, `val df = spark.read.schema(schema).json(file).cache()` and then `df.filter($"_corrupt_record".isNotNull).count()`.

  - The `percentile_approx` function previously accepted numeric type input and output double type results. Now it supports date type, timestamp type and numeric types as input types. The result type is also changed to be the same as the input type, which is more reasonable for percentiles.

  - Since Spark 2.3, the Join/Filter's deterministic predicates that are after the first non-deterministic predicates are also pushed down/through the child operators, if possible. In prior Spark versions, these filters are not eligible for predicate pushdown.

  - Partition column inference previously found incorrect common type for different inferred types, for example, previously it ended up with double type as the common type for double type and date type. Now it finds the correct common type for such conflicts. The conflict resolution follows the table below:

    <table>
      <thead>
        <tr>
          <th><b>InputA \ InputB</b></th>
          <th><b>NullType</b></th>
          <th><b>IntegerType</b></th>
          <th><b>LongType</b></th>
          <th><b>DecimalType(38,0)*</b></th>
          <th><b>DoubleType</b></th>
          <th><b>DateType</b></th>
          <th><b>TimestampType</b></th>
          <th><b>StringType</b></th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><b>NullType</b></td>
          <td>NullType</td>
          <td>IntegerType</td>
          <td>LongType</td>
          <td>DecimalType(38,0)</td>
          <td>DoubleType</td>
          <td>DateType</td>
          <td>TimestampType</td>
          <td>StringType</td>
        </tr>
        <tr>
          <td><b>IntegerType</b></td>
          <td>IntegerType</td>
          <td>IntegerType</td>
          <td>LongType</td>
          <td>DecimalType(38,0)</td>
          <td>DoubleType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
        </tr>
        <tr>
          <td><b>LongType</b></td>
          <td>LongType</td>
          <td>LongType</td>
          <td>LongType</td>
          <td>DecimalType(38,0)</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
         </tr>
        <tr>
          <td><b>DecimalType(38,0)*</b></td>
          <td>DecimalType(38,0)</td>
          <td>DecimalType(38,0)</td>
          <td>DecimalType(38,0)</td>
          <td>DecimalType(38,0)</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
        </tr>
        <tr>
          <td><b>DoubleType</b></td>
          <td>DoubleType</td>
          <td>DoubleType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>DoubleType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
        </tr>
        <tr>
          <td><b>DateType</b></td>
          <td>DateType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>DateType</td>
          <td>TimestampType</td>
          <td>StringType</td>
        </tr>
        <tr>
          <td><b>TimestampType</b></td>
          <td>TimestampType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>TimestampType</td>
          <td>TimestampType</td>
          <td>StringType</td>
        </tr>
        <tr>
          <td><b>StringType</b></td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
          <td>StringType</td>
        </tr> 
      </tbody>
    </table>

    Note that, for <b>DecimalType(38,0)*</b>, the table above intentionally does not cover all other combinations of scales and precisions because currently we only infer decimal type like `BigInteger`/`BigInt`. For example, 1.1 is inferred as double type.

  - Since Spark 2.3, when either broadcast hash join or broadcast nested loop join is applicable, we prefer to broadcasting the table that is explicitly specified in a broadcast hint. For details, see the section [Join Strategy Hints for SQL Queries](sql-performance-tuning.html#join-strategy-hints-for-sql-queries) and [SPARK-22489](https://issues.apache.org/jira/browse/SPARK-22489).

  - Since Spark 2.3, when all inputs are binary, `functions.concat()` returns an output as binary. Otherwise, it returns as a string. Until Spark 2.3, it always returns as a string despite of input types. To keep the old behavior, set `spark.sql.function.concatBinaryAsString` to `true`.

  - Since Spark 2.3, when all inputs are binary, SQL `elt()` returns an output as binary. Otherwise, it returns as a string. Until Spark 2.3, it always returns as a string despite of input types. To keep the old behavior, set `spark.sql.function.eltOutputAsString` to `true`.

 - Since Spark 2.3, by default arithmetic operations between decimals return a rounded value if an exact representation is not possible (instead of returning NULL). This is compliant with SQL ANSI 2011 specification and Hive's new behavior introduced in Hive 2.2 (HIVE-15331). This involves the following changes

    - The rules to determine the result type of an arithmetic operation have been updated. In particular, if the precision / scale needed are out of the range of available values, the scale is reduced up to 6, in order to prevent the truncation of the integer part of the decimals. All the arithmetic operations are affected by the change, i.e. addition (`+`), subtraction (`-`), multiplication (`*`), division (`/`), remainder (`%`) and positive modulus (`pmod`).

    - Literal values used in SQL operations are converted to DECIMAL with the exact precision and scale needed by them.

    - The configuration `spark.sql.decimalOperations.allowPrecisionLoss` has been introduced. It defaults to `true`, which means the new behavior described here; if set to `false`, Spark uses previous rules, i.e. it doesn't adjust the needed scale to represent the values and it returns NULL if an exact representation of the value is not possible.

  - Un-aliased subquery's semantic has not been well defined with confusing behaviors. Since Spark 2.3, we invalidate such confusing cases, for example: `SELECT v.i from (SELECT i FROM v)`, Spark will throw an analysis exception in this case because users should not be able to use the qualifier inside a subquery. See [SPARK-20690](https://issues.apache.org/jira/browse/SPARK-20690) and [SPARK-21335](https://issues.apache.org/jira/browse/SPARK-21335) for more details.

  - When creating a `SparkSession` with `SparkSession.builder.getOrCreate()`, if there is an existing `SparkContext`, the builder was trying to update the `SparkConf` of the existing `SparkContext` with configurations specified to the builder, but the `SparkContext` is shared by all `SparkSession`s, so we should not update them. Since 2.3, the builder comes to not update the configurations. If you want to update them, you need to update them prior to creating a `SparkSession`.

## Upgrading from Spark SQL 2.1 to 2.2

  - Spark 2.1.1 introduced a new configuration key: `spark.sql.hive.caseSensitiveInferenceMode`. It had a default setting of `NEVER_INFER`, which kept behavior identical to 2.1.0. However, Spark 2.2.0 changes this setting's default value to `INFER_AND_SAVE` to restore compatibility with reading Hive metastore tables whose underlying file schema have mixed-case column names. With the `INFER_AND_SAVE` configuration value, on first access Spark will perform schema inference on any Hive metastore table for which it has not already saved an inferred schema. Note that schema inference can be a very time-consuming operation for tables with thousands of partitions. If compatibility with mixed-case column names is not a concern, you can safely set `spark.sql.hive.caseSensitiveInferenceMode` to `NEVER_INFER` to avoid the initial overhead of schema inference. Note that with the new default `INFER_AND_SAVE` setting, the results of the schema inference are saved as a metastore key for future use. Therefore, the initial schema inference occurs only at a table's first access.

  - Since Spark 2.2.1 and 2.3.0, the schema is always inferred at runtime when the data source tables have the columns that exist in both partition schema and data schema. The inferred schema does not have the partitioned columns. When reading the table, Spark respects the partition values of these overlapping columns instead of the values stored in the data source files. In 2.2.0 and 2.1.x release, the inferred schema is partitioned but the data of the table is invisible to users (i.e., the result set is empty).

  - Since Spark 2.2, view definitions are stored in a different way from prior versions. This may cause Spark unable to read views created by prior versions. In such cases, you need to recreate the views using `ALTER VIEW AS` or `CREATE OR REPLACE VIEW AS` with newer Spark versions.

## Upgrading from Spark SQL 2.0 to 2.1

 - Datasource tables now store partition metadata in the Hive metastore. This means that Hive DDLs such as `ALTER TABLE PARTITION ... SET LOCATION` are now available for tables created with the Datasource API.

    - Legacy datasource tables can be migrated to this format via the `MSCK REPAIR TABLE` command. Migrating legacy tables is recommended to take advantage of Hive DDL support and improved planning performance.

    - To determine if a table has been migrated, look for the `PartitionProvider: Catalog` attribute when issuing `DESCRIBE FORMATTED` on the table.
 - Changes to `INSERT OVERWRITE TABLE ... PARTITION ...` behavior for Datasource tables.

    - In prior Spark versions `INSERT OVERWRITE` overwrote the entire Datasource table, even when given a partition specification. Now only partitions matching the specification are overwritten.

    - Note that this still differs from the behavior of Hive tables, which is to overwrite only partitions overlapping with newly inserted data.

## Upgrading from Spark SQL 1.6 to 2.0

 - `SparkSession` is now the new entry point of Spark that replaces the old `SQLContext` and

   `HiveContext`. Note that the old SQLContext and HiveContext are kept for backward compatibility. A new `catalog` interface is accessible from `SparkSession` - existing API on databases and tables access such as `listTables`, `createExternalTable`, `dropTempView`, `cacheTable` are moved here.

 - Dataset API and DataFrame API are unified. In Scala, `DataFrame` becomes a type alias for
   `Dataset[Row]`, while Java API users must replace `DataFrame` with `Dataset<Row>`. Both the typed
   transformations (e.g., `map`, `filter`, and `groupByKey`) and untyped transformations (e.g.,
   `select` and `groupBy`) are available on the Dataset class. Since compile-time type-safety in
   Python and R is not a language feature, the concept of Dataset does not apply to these languages’
   APIs. Instead, `DataFrame` remains the primary programming abstraction, which is analogous to the
   single-node data frame notion in these languages.

 - Dataset and DataFrame API `unionAll` has been deprecated and replaced by `union`

 - Dataset and DataFrame API `explode` has been deprecated, alternatively, use `functions.explode()` with `select` or `flatMap`

 - Dataset and DataFrame API `registerTempTable` has been deprecated and replaced by `createOrReplaceTempView`

 - Changes to `CREATE TABLE ... LOCATION` behavior for Hive tables.

    - From Spark 2.0, `CREATE TABLE ... LOCATION` is equivalent to `CREATE EXTERNAL TABLE ... LOCATION`
      in order to prevent accidental dropping the existing data in the user-provided locations.
      That means, a Hive table created in Spark SQL with the user-specified location is always a Hive external table.
      Dropping external tables will not remove the data. Users are not allowed to specify the location for Hive managed tables.
      Note that this is different from the Hive behavior.

    - As a result, `DROP TABLE` statements on those tables will not remove the data.

 - `spark.sql.parquet.cacheMetadata` is no longer used.
   See [SPARK-13664](https://issues.apache.org/jira/browse/SPARK-13664) for details.

## Upgrading from Spark SQL 1.5 to 1.6

 - From Spark 1.6, by default, the Thrift server runs in multi-session mode. Which means each JDBC/ODBC
   connection owns a copy of their own SQL configuration and temporary function registry. Cached
   tables are still shared though. If you prefer to run the Thrift server in the old single-session
   mode, please set option `spark.sql.hive.thriftServer.singleSession` to `true`. You may either add
   this option to `spark-defaults.conf`, or pass it to `start-thriftserver.sh` via `--conf`:

   {% highlight bash %}
   ./sbin/start-thriftserver.sh \
     --conf spark.sql.hive.thriftServer.singleSession=true \
     ...
   {% endhighlight %}

 - From Spark 1.6, LongType casts to TimestampType expect seconds instead of microseconds. This
   change was made to match the behavior of Hive 1.2 for more consistent type casting to TimestampType
   from numeric types. See [SPARK-11724](https://issues.apache.org/jira/browse/SPARK-11724) for
   details.

## Upgrading from Spark SQL 1.4 to 1.5

 - Optimized execution using manually managed memory (Tungsten) is now enabled by default, along with
   code generation for expression evaluation. These features can both be disabled by setting
   `spark.sql.tungsten.enabled` to `false`.

 - Parquet schema merging is no longer enabled by default. It can be re-enabled by setting
   `spark.sql.parquet.mergeSchema` to `true`.

 - In-memory columnar storage partition pruning is on by default. It can be disabled by setting
   `spark.sql.inMemoryColumnarStorage.partitionPruning` to `false`.

 - Unlimited precision decimal columns are no longer supported, instead Spark SQL enforces a maximum
   precision of 38. When inferring schema from `BigDecimal` objects, a precision of (38, 18) is now
   used. When no precision is specified in DDL then the default remains `Decimal(10, 0)`.

 - Timestamps are now stored at a precision of 1us, rather than 1ns

 - In the `sql` dialect, floating point numbers are now parsed as decimal. HiveQL parsing remains
   unchanged.

 - The canonical name of SQL/DataFrame functions are now lower case (e.g., sum vs SUM).

 - JSON data source will not automatically load new files that are created by other applications
   (i.e. files that are not inserted to the dataset through Spark SQL).
   For a JSON persistent table (i.e. the metadata of the table is stored in Hive Metastore),
   users can use `REFRESH TABLE` SQL command or `HiveContext`'s `refreshTable` method
   to include those new files to the table. For a DataFrame representing a JSON dataset, users need to recreate
   the DataFrame and the new DataFrame will include new files.

## Upgrading from Spark SQL 1.3 to 1.4

#### DataFrame data reader/writer interface
{:.no_toc}

Based on user feedback, we created a new, more fluid API for reading data in (`SQLContext.read`)
and writing data out (`DataFrame.write`),
and deprecated the old APIs (e.g., `SQLContext.parquetFile`, `SQLContext.jsonFile`).

See the API docs for `SQLContext.read` (
  <a href="api/scala/org/apache/spark/sql/SQLContext.html#read:DataFrameReader">Scala</a>,
  <a href="api/java/org/apache/spark/sql/SQLContext.html#read()">Java</a>,
  <a href="api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.read.html#pyspark.sql.SparkSession.read">Python</a>
) and `DataFrame.write` (
  <a href="api/scala/org/apache/spark/sql/DataFrame.html#write:DataFrameWriter">Scala</a>,
  <a href="api/java/org/apache/spark/sql/Dataset.html#write()">Java</a>,
  <a href="api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.write.html#pyspark.sql.DataFrame.write">Python</a>
) more information.


#### DataFrame.groupBy retains grouping columns
{:.no_toc}

Based on user feedback, we changed the default behavior of `DataFrame.groupBy().agg()` to retain the
grouping columns in the resulting `DataFrame`. To keep the behavior in 1.3, set `spark.sql.retainGroupColumns` to `false`.

<div class="codetabs">

<div data-lang="python"  markdown="1">
{% highlight python %}

import pyspark.sql.functions as func

# In 1.3.x, in order for the grouping column "department" to show up,
# it must be included explicitly as part of the agg function call.
df.groupBy("department").agg(df["department"], func.max("age"), func.sum("expense"))

# In 1.4+, grouping column "department" is included automatically.
df.groupBy("department").agg(func.max("age"), func.sum("expense"))

# Revert to 1.3.x behavior (not retaining grouping column) by:
sqlContext.setConf("spark.sql.retainGroupColumns", "false")

{% endhighlight %}
</div>

<div data-lang="scala"  markdown="1">
{% highlight scala %}

// In 1.3.x, in order for the grouping column "department" to show up,
// it must be included explicitly as part of the agg function call.
df.groupBy("department").agg($"department", max("age"), sum("expense"))

// In 1.4+, grouping column "department" is included automatically.
df.groupBy("department").agg(max("age"), sum("expense"))

// Revert to 1.3 behavior (not retaining grouping column) by:
sqlContext.setConf("spark.sql.retainGroupColumns", "false")

{% endhighlight %}
</div>

<div data-lang="java"  markdown="1">
{% highlight java %}

// In 1.3.x, in order for the grouping column "department" to show up,
// it must be included explicitly as part of the agg function call.
df.groupBy("department").agg(col("department"), max("age"), sum("expense"));

// In 1.4+, grouping column "department" is included automatically.
df.groupBy("department").agg(max("age"), sum("expense"));

// Revert to 1.3 behavior (not retaining grouping column) by:
sqlContext.setConf("spark.sql.retainGroupColumns", "false");

{% endhighlight %}
</div>

</div>


#### Behavior change on DataFrame.withColumn
{:.no_toc}

Prior to 1.4, DataFrame.withColumn() supports adding a column only. The column will always be added
as a new column with its specified name in the result DataFrame even if there may be any existing
columns of the same name. Since 1.4, DataFrame.withColumn() supports adding a column of a different
name from names of all existing columns or replacing existing columns of the same name.

Note that this change is only for Scala API, not for PySpark and SparkR.


## Upgrading from Spark SQL 1.0-1.2 to 1.3

In Spark 1.3 we removed the "Alpha" label from Spark SQL and as part of this did a cleanup of the
available APIs. From Spark 1.3 onwards, Spark SQL will provide binary compatibility with other
releases in the 1.X series. This compatibility guarantee excludes APIs that are explicitly marked
as unstable (i.e., DeveloperAPI or Experimental).

#### Rename of SchemaRDD to DataFrame
{:.no_toc}

The largest change that users will notice when upgrading to Spark SQL 1.3 is that `SchemaRDD` has
been renamed to `DataFrame`. This is primarily because DataFrames no longer inherit from RDD
directly, but instead provide most of the functionality that RDDs provide though their own
implementation. DataFrames can still be converted to RDDs by calling the `.rdd` method.

In Scala, there is a type alias from `SchemaRDD` to `DataFrame` to provide source compatibility for
some use cases. It is still recommended that users update their code to use `DataFrame` instead.
Java and Python users will need to update their code.

#### Unification of the Java and Scala APIs
{:.no_toc}

Prior to Spark 1.3 there were separate Java compatible classes (`JavaSQLContext` and `JavaSchemaRDD`)
that mirrored the Scala API. In Spark 1.3 the Java API and Scala API have been unified. Users
of either language should use `SQLContext` and `DataFrame`. In general these classes try to
use types that are usable from both languages (i.e. `Array` instead of language-specific collections).
In some cases where no common type exists (e.g., for passing in closures or Maps) function overloading
is used instead.

Additionally, the Java specific types API has been removed. Users of both Scala and Java should
use the classes present in `org.apache.spark.sql.types` to describe schema programmatically.


#### Isolation of Implicit Conversions and Removal of dsl Package (Scala-only)
{:.no_toc}

Many of the code examples prior to Spark 1.3 started with `import sqlContext._`, which brought
all of the functions from sqlContext into scope. In Spark 1.3 we have isolated the implicit
conversions for converting `RDD`s into `DataFrame`s into an object inside of the `SQLContext`.
Users should now write `import sqlContext.implicits._`.

Additionally, the implicit conversions now only augment RDDs that are composed of `Product`s (i.e.,
case classes or tuples) with a method `toDF`, instead of applying automatically.

When using function inside of the DSL (now replaced with the `DataFrame` API) users used to import
`org.apache.spark.sql.catalyst.dsl`. Instead the public dataframe functions API should be used:
`import org.apache.spark.sql.functions._`.

#### Removal of the type aliases in org.apache.spark.sql for DataType (Scala-only)
{:.no_toc}

Spark 1.3 removes the type aliases that were present in the base sql package for `DataType`. Users
should instead import the classes in `org.apache.spark.sql.types`

#### UDF Registration Moved to `sqlContext.udf` (Java & Scala)
{:.no_toc}

Functions that are used to register UDFs, either for use in the DataFrame DSL or SQL, have been
moved into the udf object in `SQLContext`.

<div class="codetabs">
<div data-lang="scala"  markdown="1">
{% highlight scala %}

sqlContext.udf.register("strLen", (s: String) => s.length())

{% endhighlight %}
</div>

<div data-lang="java"  markdown="1">
{% highlight java %}

sqlContext.udf().register("strLen", (String s) -> s.length(), DataTypes.IntegerType);

{% endhighlight %}
</div>

</div>

Python UDF registration is unchanged.



## Compatibility with Apache Hive

Spark SQL is designed to be compatible with the Hive Metastore, SerDes and UDFs.
Currently, Hive SerDes and UDFs are based on built-in Hive,
and Spark SQL can be connected to different versions of Hive Metastore
(from 2.0.0 to 2.3.10 and 3.0.0 to 4.2.0). Also see [Interacting with Different Versions of Hive Metastore](sql-data-sources-hive-tables.html#interacting-with-different-versions-of-hive-metastore).

#### Deploying in Existing Hive Warehouses
{:.no_toc}

The Spark SQL Thrift JDBC server is designed to be "out of the box" compatible with existing Hive
installations. You do not need to modify your existing Hive Metastore or change the data placement
or partitioning of your tables.

### Supported Hive Features
{:.no_toc}

Spark SQL supports the vast majority of Hive features, such as:

* Hive query statements, including:
  * `SELECT`
  * `GROUP BY`
  * `ORDER BY`
  * `DISTRIBUTE BY`
  * `CLUSTER BY`
  * `SORT BY`
* All Hive operators, including:
  * Relational operators (`=`, `<=>`, `==`, `<>`, `<`, `>`, `>=`, `<=`, etc)
  * Arithmetic operators (`+`, `-`, `*`, `/`, `%`, etc)
  * Logical operators (`AND`, `OR`, etc)
  * Complex type constructors
  * Mathematical functions (`sign`, `ln`, `cos`, etc)
  * String functions (`instr`, `length`, `printf`, etc)
* User defined functions (UDF)
* User defined aggregation functions (UDAF)
* User defined serialization formats (SerDes)
* Window functions
* Joins
  * `JOIN`
  * `{LEFT|RIGHT|FULL} OUTER JOIN`
  * `LEFT SEMI JOIN`
  * `LEFT ANTI JOIN`
  * `CROSS JOIN`
* Unions
* Sub-queries
  * Sub-queries in the FROM Clause

    ```SELECT col FROM (SELECT a + b AS col FROM t1) t2```
  * Sub-queries in WHERE Clause
    * Correlated or non-correlated IN and NOT IN statement in WHERE Clause

      ```
      SELECT col FROM t1 WHERE col IN (SELECT a FROM t2 WHERE t1.a = t2.a)
      SELECT col FROM t1 WHERE col IN (SELECT a FROM t2)
      ```
    * Correlated or non-correlated EXISTS and NOT EXISTS statement in WHERE Clause

      ```
      SELECT col FROM t1 WHERE EXISTS (SELECT t2.a FROM t2 WHERE t1.a = t2.a AND t2.a > 10)
      SELECT col FROM t1 WHERE EXISTS (SELECT t2.a FROM t2 WHERE t2.a > 10)
      ```
    * Non-correlated IN and NOT IN statement in JOIN Condition

      ```SELECT t1.col FROM t1 JOIN t2 ON t1.a = t2.a AND t1.a IN (SELECT a FROM t3)```

    * Non-correlated EXISTS and NOT EXISTS statement in JOIN Condition

      ```SELECT t1.col FROM t1 JOIN t2 ON t1.a = t2.a AND EXISTS (SELECT * FROM t3 WHERE t3.a > 10)```

* Sampling
* Explain
* Partitioned tables including dynamic partition insertion
* View
  * If column aliases are not specified in view definition queries, both Spark and Hive will
    generate alias names, but in different ways. In order for Spark to be able to read views created
    by Hive, users should explicitly specify column aliases in view definition queries. As an
    example, Spark cannot read `v1` created as below by Hive.

    ```
    CREATE VIEW v1 AS SELECT * FROM (SELECT c + 1 FROM (SELECT 1 c) t1) t2;
    ```

    Instead, you should create `v1` as below with column aliases explicitly specified.

    ```
    CREATE VIEW v1 AS SELECT * FROM (SELECT c + 1 AS inc_c FROM (SELECT 1 c) t1) t2;
    ```

* All Hive DDL Functions, including:
  * `CREATE TABLE`
  * `CREATE TABLE AS SELECT`
  * `CREATE TABLE LIKE`
  * `ALTER TABLE`
* Most Hive Data types, including:
  * `TINYINT`
  * `SMALLINT`
  * `INT`
  * `BIGINT`
  * `BOOLEAN`
  * `FLOAT`
  * `DOUBLE`
  * `STRING`
  * `BINARY`
  * `TIMESTAMP`
  * `DATE`
  * `ARRAY<>`
  * `MAP<>`
  * `STRUCT<>`

### Unsupported Hive Functionality
{:.no_toc}

Below is a list of Hive features that we don't support yet. Most of these features are rarely used
in Hive deployments.

**Esoteric Hive Features**

* `UNION` type
* Unique join
* Column statistics collecting: Spark SQL does not piggyback scans to collect column statistics at
  the moment and only supports populating the sizeInBytes field of the hive metastore.

**Hive Input/Output Formats**

* File format for CLI: For results showing back to the CLI, Spark SQL only supports TextOutputFormat.
* Hadoop archive

**Hive Optimizations**

A handful of Hive optimizations are not yet included in Spark. Some of these (such as indexes) are
less important due to Spark SQL's in-memory computational model. Others are slotted for future
releases of Spark SQL.

* Block-level bitmap indexes and virtual columns (used to build indexes)
* Automatically determine the number of reducers for joins and groupbys: Currently, in Spark SQL, you
  need to control the degree of parallelism post-shuffle using "`SET spark.sql.shuffle.partitions=[num_tasks];`".
* Meta-data only query: For queries that can be answered by using only metadata, Spark SQL still
  launches tasks to compute the result.
* Skew data flag: Spark SQL does not follow the skew data flags in Hive.
* `STREAMTABLE` hint in join: Spark SQL does not follow the `STREAMTABLE` hint.
* Merge multiple small files for query results: if the result output contains multiple small files,
  Hive can optionally merge the small files into fewer large files to avoid overflowing the HDFS
  metadata. Spark SQL does not support that.

**Hive UDF/UDTF/UDAF**

Not all the APIs of the Hive UDF/UDTF/UDAF are supported by Spark SQL. Below are the unsupported APIs:

* `getRequiredJars` and `getRequiredFiles` (`UDF` and `GenericUDF`) are functions to automatically
  include additional resources required by this UDF.
* `initialize(StructObjectInspector)` in `GenericUDTF` is not supported yet. Spark SQL currently uses
  a deprecated interface `initialize(ObjectInspector[])` only.
* `configure` (`GenericUDF`, `GenericUDTF`, and `GenericUDAFEvaluator`) is a function to initialize
  functions with `MapredContext`, which is inapplicable to Spark.
* `close` (`GenericUDF` and `GenericUDAFEvaluator`) is a function to release associated resources.
  Spark SQL does not call this function when tasks finish.
* `reset` (`GenericUDAFEvaluator`) is a function to re-initialize aggregation for reusing the same aggregation.
  Spark SQL currently does not support the reuse of aggregation.
* `getWindowingEvaluator` (`GenericUDAFEvaluator`) is a function to optimize aggregation by evaluating
  an aggregate over a fixed window.

### Incompatible Hive UDF
{:.no_toc}

Below are the scenarios in which Hive and Spark generate different results:

* `SQRT(n)` If n < 0, Hive returns null, Spark SQL returns NaN.
* `ACOS(n)` If n < -1 or n > 1, Hive returns null, Spark SQL returns NaN.
* `ASIN(n)` If n < -1 or n > 1, Hive returns null, Spark SQL returns NaN.
* `CAST(n AS TIMESTAMP)` If n is integral numbers, Hive treats n as milliseconds, Spark SQL treats n as seconds.
