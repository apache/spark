---
layout: global
title: "Migration Guide: Structured Streaming"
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

Note that this migration guide describes the items specific to Structured Streaming.
Many items of SQL migration can be applied when migrating Structured Streaming to higher versions.
Please refer [Migration Guide: SQL, Datasets and DataFrame](../sql-migration-guide.html).

## Upgrading from Structured Streaming 4.5 to 5.0

- Since Spark 5.0, the internal config
  `spark.sql.streaming.statefulOperator.checkCorrectness.enabled`, which Spark 4.5 deprecated (see
  [SPARK-62866](https://issues.apache.org/jira/browse/SPARK-62866)), is removed. Spark always fails
  a streaming query in which a stateful operator follows one of these operators, because the query
  can return wrong results:
  - A streaming aggregation or `distinct` in Update or Complete output mode. In Update mode, an
    aggregation emits a group's row again in every trigger in which the group gets new rows, and a
    `distinct` emits a row again in each later trigger in which a duplicate of it arrives; in
    Complete mode, both emit every row at each trigger. The downstream operator takes each emitted
    row as a new row, and can also drop rows older than the watermark as late.
  - `flatMapGroupsWithState`, `mapGroupsWithState` or `applyInPandasWithState` with an event time
    timeout. Its user function can emit rows with event times older than the watermark, which the
    downstream operator can drop as late, and it can emit a row for a key again in a later trigger,
    which the downstream operator takes as a new row. This holds in any output mode of the operator:
    Spark cannot check what the function emits.

  A `distinct` here is a SQL `SELECT DISTINCT` or `UNION`. The Dataset method `distinct()` is an
  alias for `dropDuplicates()`, which emits each row only once, and does not count as such an
  upstream operator. A `dropDuplicates` whose columns do not include the event time column does not
  count as such a downstream operator. The only exception to the failure is a session that turns off
  all streaming unsupported-operation checks with `spark.sql.streaming.unsupportedOperationCheck`.
  Earlier versions let such a query run, with only a warning, when
  `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` was set to `false`.
  Some of those queries returned correct results, because their downstream operator dropped or
  re-counted no rows; they fail now too. Setting
  `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to `false` now fails with an error, also
  when it is set in the Spark configuration of an application, as for other removed configs; remove
  the setting. Setting it to `true`, the old default, is accepted and has no effect. Such a query
  also fails when it restarts from an existing checkpoint. The error names the upstream operator and
  the primary fix. The fixes are:
  - For an aggregation or `distinct`, run the query in Append output mode. In that mode, each
    streaming aggregation and `distinct` must group by a column that has a watermark,
    `mapGroupsWithState` must be replaced with `flatMapGroupsWithState` in Append mode, streaming
    data cannot be sorted, and a real-time trigger cannot be used.
  - For an event time timeout, use `transformWithState` with an event time column instead. It fails
    the query when its function emits a row older than the watermark. If the logic does not need
    event time, use a processing time timeout or no timeout instead, replace `mapGroupsWithState`,
    whose output rows are updates, with `flatMapGroupsWithState` in Append mode, and run the query
    in Append output mode if it has no streaming aggregation or `distinct`. Either way, Spark cannot
    check what the function emits: make it emit each row once, and never with an event time older
    than the watermark.
  - In all cases, you can instead run the downstream stateful operator in a separate query that
    reads the output of the upstream operator from a sink. After an aggregation or `distinct` in
    Update or Complete output mode, or a function that emits a row for a key again, that query reads
    a row again each time it is written, so it must handle updated rows.

  A rewrite that adds, removes or replaces a stateful operator must start from a new checkpoint
  location. (See [SPARK-62617](https://issues.apache.org/jira/browse/SPARK-62617) for more details.)

## Upgrading from Structured Streaming 4.4 to 4.5

- Since Spark 4.5, in a new streaming query, a streaming union no longer merges two of its inputs
  that hold stateful operators, such as joins or deduplications, over different sources, when the
  sources that they do not share have no data in a micro-batch. Earlier, the optimizer saw them as
  equal plans in such a micro-batch, so the number of stateful operators changed between
  micro-batches, and the query could fail, for example with `CANNOT_LOAD_STATE_STORE`, or silently
  miss rows, for example when a join has no watermark. This applies to a streaming union directly
  under a deduplication, such as `dropDuplicates`, `dropDuplicatesWithinWatermark`, `distinct()`,
  SQL `UNION` or `SELECT DISTINCT`: for example, to stream-stream joins of each input with one
  shared right input, unioned under `dropDuplicates`. Inputs over the same source are merged in
  every micro-batch, as before. Queries restarted from existing checkpoints keep the earlier
  behavior, so they can still fail or silently miss rows. To get the fix, start the query with a
  new checkpoint location.

- Since Spark 4.5, a new streaming query plans a stream-stream inner or outer join over a
  streaming union as one join. Earlier versions planned one join per union input, with
  `spark.sql.optimizer.pushDownJoinThroughUnion.enabled`, for an inner or left outer join whose
  right side is broadcast. Each of those joins keeps its own state, so the query could fail
  with `CANNOT_LOAD_STATE_STORE` when the number of joins changed between micro-batches or
  restarts, for example when an input had no data in a micro-batch.
  - Watermarks: as for other stateful operators over a union, the union's columns carry the
    watermark definition of the first union input only. So when the first input has a watermark,
    such a join drops late rows of every union input by the first input's watermarked column:
    it drops a row of an input that declares its watermark on another column, or none, even when
    the row is on time by that input's own watermark. When the first input has no watermark,
    late rows are not dropped, and unless the watermark of the other side is on a join key, the
    join evicts no state, even for inputs that have a watermark. This is a known limitation. To
    judge every input by its own watermark, declare the watermark on the same column in every
    union input, or, for an inner join or an outer join that preserves only the union's side, join
    each input separately and union the results. Do not do this for a full outer join, or an
    outer join that preserves the other side: the unmatched rows of that side would be output once
    per union input, and its rows that match only some of the inputs would be output again,
    padded with nulls, by the joins of the other inputs.
  - Shuffles: union inputs that are already partitioned on the join keys, for example because
    they were aggregated or deduplicated on those keys, are shuffled again with the other inputs.
  - Queries restarted from checkpoints written by earlier Spark versions keep their previous
    behavior, including the cases above in which the number of joins can change, and
    `spark.sql.optimizer.pushDownJoinThroughUnion.enabled` can still change it for them. To get
    the single join for such a query, start it from a new checkpoint location.

- Since Spark 4.5, a new streaming query plans a stream-stream left semi join whose left input
  is a streaming union as one join per union input, as Spark 4.4 and 4.3 do, so each join drops
  late rows of its union input, and evicts its state, by that input's own watermark (see
  [SPARK-62903](https://issues.apache.org/jira/browse/SPARK-62903)). In those versions, the
  number of these joins could change between micro-batches, for example when a source returned
  its data as a union whose number of parts changed; a new query now plans the same joins in
  every micro-batch. The joins
  read the same source data, and the query keeps one offset-log entry per source. When the
  joins can't share one scan of the right input, for example when the union inputs filter on
  different keys, each join scans it, and the right input's `numInputRows` counts its rows once
  per join. The joined rows are not affected. `explain()` or `EXPLAIN` of a streaming DataFrame
  that has not started shows such a join as one join over the union also when a query started from
  it plans one join per union input, as that decision is made when the query starts; `explain()`
  of the started query shows the joins that it runs.
  - Each join reads its own copy of the right input, so the query plans one join per union input
    only when the copies give the same rows, or differ only in the ways listed below, in which Spark
    4.3 also lets them differ. The right input can then hold projections, filters, watermarks,
    unions, repartitions, sorts, `distinct`, `explode` and other generators, time windows
    (`window()`), views and hints, with deterministic expressions, over streaming sources or batch
    data (in-memory data, files and tables, read by each join, as in Spark 4.3). It can also hold
    `dropDuplicates`, `dropDuplicatesWithinWatermark`, aggregations, and a join of streams or of a
    stream with a batch input: each join keeps its own copy of the state, so the state is as large
    as one copy times the number of union inputs. It can also hold a limit or a sample. The copies
    can keep different rows when a deduplication uses only some of the columns and several rows with
    a key differ in the other columns, when a limit or a sample keeps some of the rows, when an
    aggregate function depends on the order of its rows, such as a sum of doubles, `first` or
    `collect_list` (not observed in testing), when a table changes between the reads of two joins,
    and when a source gives other rows on each scan. This is as in Spark 4.3. In the right input,
    the current time and date, such as `current_timestamp()` and `current_date()`, count as
    deterministic, since every copy reads the timestamp of the micro-batch. A right input with a
    window function, an operator that runs user code, such as a typed `map` or `mapInPandas`, or a
    non-deterministic expression, such as `rand()`, `uuid()` or `input_file_name()`, is not copied,
    also when its copies would give the same rows, for example with `rand() >= 0`.
    Then every stream-stream left semi join of the query that has a union on its left side is
    planned as one join over the union, where Spark 4.4 and 4.3 plan one join per union input. It is
    also planned as one join when an input of the union holds a stream-stream inner, left outer,
    right outer or full outer join, which the split join can be pushed through (a full outer join
    can become a left or right outer join when the semi join's condition reads one of its sides):
    below that join, the split semi join evicts the input by the column that its condition bounds,
    and when that is not the event time by which the join drops the input's late rows, the query
    fails when its first micro-batch is planned. It is also planned as one join when an input of the
    union reads a static relation, for example in a join of a streaming plan with a static one, of
    any type, or in a `LATERAL` subquery or a correlated scalar subquery over a static table: the
    split semi join could move onto the static side, where it outputs the static rows again in every
    micro-batch in which the right input has the key, and the rows of the other side are then output
    again. When a new query starts, Spark also checks the plan that splits the join: if the check
    that stream-stream joins run when the first micro-batch is planned would reject it, such as a
    stateful operator or a join after the semi join that drops late rows by a union column that only
    some inputs watermark, the query is planned as one join over the union instead, and Spark logs a
    warning with the cause. A query with a real-time trigger keeps one join too. A query that
    started in micro-batch mode with the split keeps it, so restart it in real-time mode only from a
    new checkpoint. A query that sets the internal
    `spark.sql.optimizer.propagateEmptyRelationCanPruneStreamingUnionChildren` to `true`, which
    removes a union input without data in a micro-batch and so would change the joins between
    micro-batches, also keeps one join. An input of the union with a streaming aggregation that
    groups by a column, including a SQL `SELECT DISTINCT`, is split. Only when
    `spark.sql.optimizer.canPushStatefulJoinThroughStreamingAggregate` is `true` does the query keep
    one join for such an aggregation, as a split join can then move below it in a micro-batch in
    which the right input has no data, which fails the query. A union input with a deduplication,
    such as the DataFrame `distinct()` or `dropDuplicates`, is split in either case. A
    non-deterministic filter above the union, such as `a.union(b).where(t > current_timestamp() -
    INTERVAL 1 DAY)`, is not pushed below it, so the join above that filter is planned as one join
    over the union, as in Spark 4.3, and can drop on-time rows without a warning. Such a filter does
    not change whether the other stream-stream left semi joins of the query over a union are split.
  - The query decides this once, when it first starts, and the checkpoint records it. So whether the
    join is split stays the same in every micro-batch and across restarts, also when the query
    changes later. A query whose join is split plans one join per union input, so adding or removing
    an input of the union, like adding or removing a left semi join over a union, changes its
    stateful operators and needs a new checkpoint location. If a restarted query adds a
    non-deterministic expression, such as `rand()`, to the right input of a join that was split, the
    copies can give different rows, as in Spark 4.3. After such a change, start the query from a new
    checkpoint location.
  - Each join judges its union input by that input's own watermark, and Spark 4.4 runs such a query
    without the checks below, so some new queries that ran on Spark 4.4 now fail. A join condition
    that bounds a union column by a column of the right input without a watermark fails when the
    query starts, with `STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE`. To run such a query,
    declare a watermark on that column in that input, or set the internal
    `spark.sql.optimizer.canPushStatefulLeftSemiJoinThroughStreamingUnion` to `false` before the
    first start, which plans one join over the union, or set the internal
    `spark.sql.streaming.join.legacy.acceptUnsafeWatermarkDirection` to `true`, which logs a warning
    instead. A new query whose split plan would fail with
    `STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF` when the first micro-batch is planned, such as
    one with a deduplication or a stream-stream join after the semi join on a column that only some
    union inputs watermark, keeps one join instead, as described above, so it fails with that error
    only when the single join fails too. Its first offset-log entry records one join, so a restart
    from the same checkpoint location keeps one join, also after the query is changed as the error
    message says, and only a new checkpoint location lets Spark decide again whether to split it.
    Only a query whose plan Spark cannot optimize when it starts keeps its split recorded after such
    a failure. A query that keeps one join judges every union input by the first input's watermark,
    so it can drop rows of another input that are on time by their own watermark, without an error.
  - Queries restarted from existing checkpoints keep the plan rules of the Spark version that
    wrote them, including the cases in which that version fails.

- Since Spark 4.5, a new streaming query whose only stateful operator is a stream-stream join
  can retain watermarked timestamp columns even when they are not selected. This applies when
  the optimizer sees no unexpanded CTEs, the join condition contains only equality keys after
  predicate pushdown, and each input has at most one watermarked column, which must be a
  timestamp. Eligible joins use the timestamps to filter late input rows and store them in join
  state. A left semi join that is planned as one join per union input has more than one stateful
  operator, so it is not eligible. Checkpoints from earlier Spark versions keep their previous
  behavior.
  On restart, editing the join condition or a filter that compares the two inputs can change
  whether the join qualifies and which columns it stores. An incompatible schema can fail
  with `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` or
  `STREAM_STREAM_JOIN_STATE_TIMESTAMP_COLUMN_CHANGED`.

- Since Spark 4.5, a `TRY_CAST` of a map whose key cast Spark does not know to keep distinct keys
  distinct, and whose keys can be compared, is nullable, as the cast returns `NULL` when two keys
  become equal, for example from `MAP<BIGINT, INT>` to `MAP<DOUBLE, INT>`. So is a `TRY_CAST`
  that holds such a map cast in an array element, map value or struct field declared `NOT NULL`
  when every array element, map value and struct field around it up to the result is declared
  `NOT NULL` too, for example from `STRUCT<m: MAP<BIGINT, INT> NOT NULL>` to
  `STRUCT<m: MAP<DOUBLE, INT> NOT NULL>`, as the whole result then becomes `NULL` when the map
  cast fails. A query can fail to restart if its checkpoint records a previously non-nullable
  result of such a `TRY_CAST` in its state, as can happen with checkpoints created before
  Spark 4.3. The query can report
  `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` for a state key, such as a grouping key, or
  `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` for a state value, such as an input column retained
  by a stream-stream join. `spark.sql.legacy.castMapAllowDuplicateKeys` does not restore the
  previous nullability. You can use a new checkpoint location to start with fresh state, or set
  `spark.sql.streaming.stateStore.stateSchemaCheck` to `false` to bypass these schema
  compatibility errors for the query.

- Since Spark 4.5, the results of `kll_sketch_get_quantile_bigint`, `kll_sketch_get_quantile_float`
  and `kll_sketch_get_quantile_double` are nullable even for non-NULL inputs by default. A query
  can fail to restart if its checkpoint records a previously non-nullable result in its state,
  as can happen with checkpoints created before Spark 4.3. The query can report
  `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` for a state key, such as a grouping key, or
  `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` for a state value, such as an input column retained
  by a stream-stream join. To restore the previous nullability and the error when a getter
  evaluates an empty sketch, set `spark.sql.legacy.kllSketchGetQuantile.failOnEmptySketch` to
  `true` before analyzing the query on each restart. You can also use a new checkpoint location
  to start with fresh state, or set `spark.sql.streaming.stateStore.stateSchemaCheck` to `false`
  to bypass these schema compatibility errors for the query.

- Since Spark 4.5, in a new streaming query, the optimizer keeps a streaming limit in every
  micro-batch. Earlier, it removed the limit in a micro-batch in which the input of the limit had no
  more rows than the limit, for example because its source had no data in that micro-batch. Such a
  limit keeps state, so the stateful operators changed between micro-batches. The query could then
  fail with `CANNOT_LOAD_STATE_STORE`, for example `a.limit(3).union(b)` in Append mode, or the same
  union under an aggregation in Complete mode, in a micro-batch in which only `b` has data. With
  more than one limit, the query could also return fewer rows without an error: in
  `a.limit(2).union(b.limit(4))`, the limit on `b` read the count of the removed limit on `a`.
  Queries restarted from existing checkpoints keep the earlier behavior, so they can still fail, or
  return fewer rows when the query has more than one limit. To get the fix, start the query with a
  new checkpoint location.

- Since Spark 4.5, in a new streaming query, the optimizer no longer replaces a streaming
  aggregation that only groups, such as a SQL `SELECT DISTINCT` or a `GROUP BY` without aggregate
  functions, with a projection when it is under a `LIMIT 1` or when its input has distinct
  grouping keys, for example when its input is a `LIMIT 1`. It still does so when the aggregation
  reads the output of another streaming aggregation. Earlier, such a query did not keep the groups
  of the aggregation in its state, so in Complete output mode the result table lost the groups of
  earlier micro-batches: `SELECT DISTINCT value FROM t LIMIT 1` returned no row in any micro-batch
  after the first one that returned a row. In Append output mode, the results were correct, but
  the query could emit a group before the watermark passed it. Now such a query runs one more
  stateful aggregation, and in Append output mode it emits the group after the watermark passes
  it, as other aggregations do. The checks for stateful aggregations also apply to it, so a new
  query that ran before can now fail in its first micro-batch, for example with
  `STATE_STORE_UNSUPPORTED_OPERATION_BINARY_INEQUALITY` when it groups by a string with a
  non-binary collation, such as `UTF8_LCASE`, or by an array or a struct with such a string. In
  Append output mode, it can also fail with `MULTIPLE_EVENT_TIME_COLUMNS` when it groups by more
  than one event-time column, or with `STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF` when the
  aggregation is over a stream-stream join, as the same aggregation without the `LIMIT 1` does.
  Queries restarted from existing checkpoints keep the earlier behavior. To get the fix, start
  the query with a new checkpoint location.

- Since Spark 4.5, a stream-stream join no longer matches rows whose equality key is NULL, as in
  batch joins: an inner or left semi join drops such a row, and an outer join outputs it at once,
  padded with NULLs, when it comes from a side the join preserves, and drops it otherwise. This
  also applies to queries restarted from existing checkpoints, so a query whose earlier output
  contained such matches returns different rows after the upgrade. Null-safe equality (`<=>`)
  still matches NULL keys. To restore the previous behavior, set
  `spark.sql.streaming.join.skipNullEqualityKeys.enabled` to `false`. Then only a NULL in the
  watermarked key is skipped, and, on a new checkpoint whose left input the join evicts by the
  right input's watermarked key at another position, also a NULL in the left input's side of that
  key. (See
  [SPARK-61382](https://issues.apache.org/jira/browse/SPARK-61382) for more details.)

- Since Spark 4.5, a stream-stream join keeps each buffered row until no later row of the other
  input can match it, also when its range condition adds whole days to a time or casts a time to
  a number. Earlier versions counted a day as 24 hours, although Spark adds days in the session
  time zone, where a day can last 23 or 25 hours, and counted a cast such as
  `CAST(ts AS BIGINT)` as exact, although it drops the fraction of a second. Such a join could
  remove a row too early, so it lost a match, and an outer join emitted the row with nulls
  before the match arrived. Now the join keeps these rows longer:
  - for each addition or subtraction of a day-time interval of 24 hours or more, such as
    `INTERVAL 1 DAY`, `INTERVAL 24 HOURS` or `INTERVAL 36 HOURS`, or of a calendar interval
    with days, by the range of UTC offsets of the session time zone: not at all in a zone with
    a fixed offset, such as UTC, one hour in `America/Los_Angeles`, and at most 36 hours;
  - one unit of the target type longer for each cast of a value with a fractional part, such as
    a time, to an integral type, or to a DECIMAL with fewer fractional digits, such as one second
    for `CAST(ts AS BIGINT)`; a cast from an integral type adds nothing;
  - between 256 and 512 seconds longer for each cast to FLOAT, and each FLOAT addition or
    subtraction, in a comparison of two times between 2004 and 2038, about 425 seconds for a
    time in 2026, since FLOAT rounds such a time to a multiple of 128 seconds.

  The join keeps more state, emits unmatched outer rows later, and its output watermark, which
  later stateful operators use, can fall further behind, by up to the same amount. A condition
  that adds the times of both inputs through casts, as in
  `CAST(lt AS BIGINT) + CAST(rt AS BIGINT) > c`, gets no cutoff in a new query, as the entry below
  on time ranges whose bound does not rise describes. A query restarted from a checkpoint written
  by an earlier Spark version, and the legacy mode, still give it a cutoff that a later row far
  above the watermark can undercut, so such a join can still lose matches there. The checkpoint
  does not record the session time zone, so a query restarted in another zone uses that zone's
  margin.
  Queries restarted from checkpoints written by earlier Spark versions keep their previous
  behavior.

- Since Spark 4.5, a stream-stream join derives a state cutoff from a range condition through
  `unix_seconds`, `unix_millis`, `unix_micros`, `unix_timestamp` and `to_unix_timestamp` of a
  timestamp, as it does through a cast to a number. Earlier versions derived none, so an inner
  join with such a condition kept its state without bound, and an outer or left semi join that
  only such a condition bounds failed to start. Now the inner join evicts its state, and its output
  watermark follows those cutoffs, so a stateful operator after it can emit later; the outer or
  left semi join starts. A row stays one second or one millisecond longer for each call of the
  functions other than `unix_micros`, since they round to their unit. A condition that adds the
  times of both inputs, as in `unix_seconds(lt) + unix_seconds(rt) > c`, still gives no cutoff.
  As with a cast, the join keeps the lowest cutoff of all the comparisons in its condition, so a
  comparison through these functions that is looser than another one keeps rows as long as the
  looser one needs: with both `lt >= rt - INTERVAL 10 MINUTES` and
  `unix_seconds(lt) >= unix_seconds(rt) - 3600`, the join now keeps about an hour of state instead
  of 10 minutes. Queries restarted from checkpoints written by earlier Spark versions keep their
  previous behavior.

- Since Spark 4.5, with artifact isolation on, a streaming query uses the artifacts of its own
  session, a clone of the session that started it, as a batch query of the session does.
  Artifact isolation is on by default in Spark Connect, and in Scala and Java sessions without
  Hive support, except in spark-shell, which turns it off.
  - The Python UDFs of the query, and the readers and writers of its Python data sources, now see
    the files and Python files that the session added with `addArtifact` or `addArtifacts`.
  - They no longer see files that are only in the default context, such as `--files` or
    `spark.files` entries, or files added with `SparkContext.addFile`. Python files given with
    `--py-files` or `spark.submit.pyFiles` stay importable, as the
    [Core migration guide](../core-migration-guide.html) describes for
    [SPARK-62000](https://issues.apache.org/jira/browse/SPARK-62000).
  - Code on the stream thread outside the execution of a batch now resolves files to the folder
    of that session. Examples are `SparkFiles.get` in a custom source or in the `onQueryStarted`
    callback of a streaming query listener. The other callbacks of a listener keep the previous
    behavior.
  - To restore the previous behavior, set `spark.sql.streaming.propagateArtifactState.enabled` to
    `false`.

  (See [SPARK-61959](https://issues.apache.org/jira/browse/SPARK-61959) for more details.)

- Since Spark 4.5, a new streaming query fails when its first micro-batch is planned if an
  aggregation, deduplication or other operator that drops late rows follows a stream-stream join,
  and the operator's event time can come from an input of that join that has a watermark but no
  state cutoff: no watermark in the join keys and no time range that bounds it by the other input's
  watermark. Such a query could drop joined rows as late. This applies in append and update modes.
  An input that has its event time only inside a struct, array or map column counts as having no
  cutoff. Add a watermark in the join keys or a time range on that input, with the event time as a
  top-level column. With a watermark in the join keys, the check does not reject the query: when the
  input's side of the key is its event-time column plus one constant that moves it forward, the
  join's output watermark accounts for the shift (see the entry below on such keys), and other keys,
  including a key column that the input computes from its event time, are not checked yet (see
  [SPARK-62766](https://issues.apache.org/jira/browse/SPARK-62766)), except a left input evicted
  by another key, as the entry below on equality keys of different watermarks describes. A query
  restarted from a checkpoint written before Spark 4.5 keeps the earlier output watermark for a key
  that is the input's event-time column plus one constant that moves it forward, so Spark logs a
  warning for it that names the input and the key; starting the query from a new checkpoint
  location fixes it. Nor is an input whose event time reaches the later operator only through an
  operator that computes it, such as a typed map or mapInPandas, through a value computed from
  columns of both inputs of the join, such as `least(leftTime, rightTime)` or a struct of both
  inputs' columns, or through a stateful operator that does not drop late rows by it, such as
  transformWithState or flatMapGroupsWithState without an event-time timeout (see
  [SPARK-62802](https://issues.apache.org/jira/browse/SPARK-62802)). Queries restarted from
  checkpoints written before Spark 4.5 only log a warning; to fix such a query, change it and start
  it from a new checkpoint location.

- Since Spark 4.5, a stream-stream join that evicts its state by an equality on a watermarked
  column reports a lower output watermark when one input's side of that equality is written as
  its own event-time column plus one constant that moves it forward: a day-time interval, a
  calendar interval without months, or `timestampadd` in a unit up to `HOUR`. With
  `leftTime = rightTime + INTERVAL 1 SECOND`, the join keeps a right row until
  `rightTime + INTERVAL 1 SECOND` is at or below the watermark, so it can still output right rows
  whose `rightTime` is up to one second below the watermark. Earlier versions reported the
  watermark itself as the output watermark, so a later stateful operator, such as a window
  aggregation on `rightTime`, dropped those joined rows as late. Now the output watermark is the
  watermark minus the shift, so such an operator keeps those rows, and emits its results later,
  by up to the shift. Spark adds whole days in the session time zone, where a day can last 23 or
  25 hours, so for an interval of a day or more the shift also counts the zone's range of UTC
  offsets: nothing in a zone with a fixed offset such as UTC, and one hour in
  `America/Los_Angeles`. Other keys keep the watermark, including a key column that the query
  computes before the join, as in `withColumn("k", $"rightTime" + expr("INTERVAL 1 SECOND"))`
  followed by `leftTime = k`. With `spark.sql.streaming.statefulOperator.allowMultiple` set to
  `false`, later stateful operators use the global watermark, so nothing changes for them.
  Queries restarted from checkpoints written by earlier Spark versions keep their previous
  behavior.

- Since Spark 4.5, a struct that `SELECT * EXCEPT` or the `|> DROP` pipe operator rebuilds when it
  excludes some of the struct's fields is NULL when the input struct is NULL, and is nullable
  whenever the input struct column is nullable, even if no input is NULL. Previously, it was a
  non-nullable struct whose remaining fields were NULL. As a result, an existing query started
  before Spark 4.3 that keeps such a struct in its state, for example as a grouping or
  deduplication key, fails to restart with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To
  recover, use a new checkpoint location, or set `spark.sql.streaming.stateStore.stateSchemaCheck`
  to `false`. Note that the state of such a query can hold a struct of NULL fields for NULL inputs.
  The same holds for a query started on Spark 4.3 or later, which restarts and then puts new NULL
  inputs under a separate NULL key. To drop such keys, use a new checkpoint location. A
  stream-stream join whose output such an exclusion reads, for example
  `SELECT * EXCEPT (l.data.a) FROM l JOIN r ON ...`, also stores different columns in its state,
  so it fails to restart from a checkpoint of an earlier version with
  `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE`. To recover, use a new checkpoint location.

- Since Spark 4.5, a new streaming query fails when it starts if the eviction of one of its
  stream-stream joins is known to lose matches or never output unmatched rows. For a left outer,
  left semi, right outer or full outer join, the check reads each input whose unmatched rows the
  join outputs with NULLs or, in a left semi join, drops: the left input of a left outer or left
  semi join, the right input of a right outer join, and both inputs of a full outer join. It
  rejects such an input in these cases:
  - The join has an equality on a watermarked column, and the other input has no watermark. For
    example, a left outer join on `leftTime = rightTime` with a watermark only on `leftTime`: a
    later right row is never late, so it can match a left row that the join already output with
    NULLs. To fix the query, define a watermark on the other input.
  - The other input's side of the equality that the join evicts by is that input's event-time
    column, or the end of its window, shifted backward by constants, such as
    `leftTime = rightTime - INTERVAL 10 SECONDS`: a later right row that is not late can still
    match a left row that the join already evicted. To fix the query, move the shift to the other
    side of the equality, as in `leftTime + INTERVAL 10 SECONDS = rightTime`.
  - The join has no equality on a watermarked column, and no range condition bounds the input by
    the other input's watermark, so the join never evicts the input and never outputs its
    unmatched rows. Earlier versions already rejected such a join when no input was bounded; a
    full outer join now needs both inputs bounded. To fix the query, add a range condition that
    bounds the input's event-time column from below by the other input's, such as
    `leftTime >= rightTime - INTERVAL 1 HOUR`.

  A new query with a stream-stream inner join that has an equality on a watermarked column fails
  in the second case, for each input whose other input has a watermark, since the join then loses
  the match.

  The check does not decide other forms of the other input's side of the equality yet, and joins
  with them keep running as before (see SPARK-62794); nor does it decide the cases that
  SPARK-62002, SPARK-62883 and SPARK-61990 track.

  A query restarted from a checkpoint written by an earlier version keeps running and only logs a
  warning. To fix such a query by changing its join condition, start the fixed query from a new
  checkpoint, because the join's state stores its rows by the values of the equality's keys.

- Since Spark 4.5, a stream-stream join evicts the state of an input with its own watermark by
  the TIMESTAMP column of that input that the join condition bounds, for example by `expiry` in
  `rightTime BETWEEN leftTime AND expiry`, or by a column of it cast to TIMESTAMP that the
  condition bounds, for example by `CAST(leftDate AS TIMESTAMP)`. Earlier versions evicted by the
  event time with the cutoff of that column, and could emit outer join rows too early and lose
  matches. A cast from STRING, FLOAT, DOUBLE or VARIANT, which can fail on a malformed value, unless
  it is in TRY mode as `try_cast` writes it, and a cast of an expression over a column, such as
  `CAST(expirySec + 3600 AS TIMESTAMP)`, give the input no cutoff. A cast from DATE or TIMESTAMP_NTZ
  outside TRY mode fails only for a value beyond the TIMESTAMP range: eviction never evicts a row
  whose value lies above that range, and evicts one whose value lies below it at once. Under
  `try_cast`, such a value gives NULL, so the row can never match: an outer join emits it when it
  arrives, and no join keeps it in state.
  - New queries: an operator that drops late rows, such as a window aggregation, fails a new query
    at its first micro-batch when it follows such a join and its event time can come from that
    input, as described above for an input without a state cutoff. Bound the event time of that
    input by the other input's watermark too.
  - Inputs bounded only through other values: a query started from a new checkpoint no longer evicts
    an input with its own watermark that the condition bounds only through a column or expression
    that eviction cannot evaluate exactly, such as a numeric column, a cast that can fail outside
    TRY mode, or arithmetic inside a cast. Earlier versions applied that cutoff to the event time,
    which could evict rows that still match. An inner or left semi join keeps such an input's state
    and logs a warning at its first micro-batch, and an outer join that emits its unmatched rows
    fails at its first micro-batch with `STREAMING_JOIN_OUTER_INPUT_NOT_EVICTED`. A new query in
    which an operator that drops late rows by that input's event time follows the join also fails at
    its first micro-batch, as described above. Bound the event time of that input, or a TIMESTAMP
    column of it, by the other input's watermark.
  - NULL eviction columns: in such a join, and in a time-interval join such as
    `rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES`, a row whose eviction column
    is NULL can never match. An outer join now emits it when it arrives, and no join keeps it in
    state.
  - Restarted queries: a query restarted from a checkpoint of an earlier version keeps the
    earlier eviction, with the earlier handling of NULL values, in every micro-batch, so that a
    micro-batch that it runs again after a failure evicts and emits what its first attempt did.
    It keeps evicting an input bounded only through other values by its event time, so that its
    state stays bounded. For an input that the condition bounds only through another column, that
    eviction can miss matches, so the query logs a warning at its first micro-batch; start it
    from a new checkpoint to use the new eviction.
  - State format version 4 still orders the state of each input by its watermarked join key or
    its event time. It evicts an input by another column, or by a column cast to TIMESTAMP, by a
    scan of that input's whole state in each micro-batch, instead of through the index of its
    state.
- Since Spark 4.5, a stream-stream join whose watermarks are on different equality keys of its
  two inputs evicts the state of the left input by the key that the right input's watermark
  bounds. For example, in `la = ra AND lb = rb` with watermarks on `la` and `rb`, the left input
  is evicted by `lb`, and the right input by `ra`. Earlier versions evicted both inputs by
  `la = ra`, so they could evict a left row that a later right row still matches.
  - New queries: an operator that drops late rows, such as a window aggregation, fails a new query
    at its first micro-batch when it follows such a join and its event time can come from the
    left input, as that input's state keeps rows of any event time, with
    `STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.EVICTED_BY_ANOTHER_KEY`, unless the left
    input's side of that key is a watermarked column of it, such as its event time or window, or
    its event time shifted by one constant of known length, as the entry above on such keys lists,
    that never moves it forward or that the join's output watermark accounts for. A shift by
    months or by `timestampadd` in `DAY` or a longer unit fails. Move the right input's watermark
    to its side of the equality on which the left watermark is set, such as `ra` for `la = ra`.
  - Restarted queries: a query restarted from a checkpoint of an earlier version keeps evicting
    both inputs by the same key in every micro-batch. Start it from a new checkpoint to use the
    new eviction.
  - State format version 4 still orders the state of both inputs by the first watermarked key.
    It evicts a left input by another key by a scan of that input's whole state in each
    micro-batch.

- Since Spark 4.5, the internal config
  `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` is deprecated, and it will be
  removed in Spark 5.0. Setting it logs a deprecation warning; its behavior does not change. Setting
  it to `false` lets a streaming query that the correctness check for chained stateful operators
  rejects run with only a warning, and such a query can return wrong results. A stateful operator
  after a streaming aggregation or SQL `DISTINCT` (such as `SELECT DISTINCT`, or `UNION` without
  `ALL`) in Update or Complete output mode takes each row that the upstream operator emits again as
  a new row. The DataFrame and Dataset method `distinct()` is `dropDuplicates()`, which emits each
  distinct row only once, so the check does not reject a stateful operator after it. A stateful
  operator after `flatMapGroupsWithState`, `mapGroupsWithState` or `applyInPandasWithState` with an
  event time timeout can drop rows of its output as late, or take a row that the function emits
  again for a key as a new row. Instead of setting the config, change the query: run an aggregation
  or SQL `DISTINCT` in Append output mode; use `transformWithState` with an event time column
  instead of an event time timeout; or run the downstream stateful operator in a separate query that
  handles updated rows. `transformWithState` with an event time column fails the query when its
  function emits a row older than the watermark, but nothing stops its function from emitting a row
  for a key again in a later trigger, which a downstream aggregation then counts again. Spark cannot
  check what the function emits: make it emit each row once, and never with an event time older than
  the watermark. (See [SPARK-62866](https://issues.apache.org/jira/browse/SPARK-62866) for more
  details.)

- Since Spark 4.5, a stream-stream join removes a row from its state only by a time range that,
  written as `leftTime > ...`, adds the other input's watermarked time, such as
  `leftTime > rightTime - INTERVAL 5 SECONDS` or
  `CAST(leftTime AS LONG) - CAST(rightTime AS LONG) > 2`, so that the range moves forward with that
  watermark. Two other kinds of conditions no longer remove rows:
  - A condition without the other input's time, such as `CAST(leftTime AS LONG) > 10`. Earlier
    versions kept every row above that fixed time, whatever the other conditions allowed, so a
    left outer join with `leftTime > rightTime - INTERVAL 5 SECONDS AND
    CAST(leftTime AS LONG) > 10` never output its unmatched left rows. It now outputs them.
  - A condition that, written as `leftTime > ...`, subtracts the other input's time, such as
    `CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100`, which reads
    `leftTime > 100 - rightTime`. Earlier versions removed rows that later rows of the other
    input still matched, so the join lost those matches. It now keeps them.

  A new outer join without a watermark in the join keys whose only time ranges on an input it
  emits are of these two kinds now fails in its first micro-batch, because it would never output
  its unmatched rows, when that input has a watermark of its own. When it has none, the join logs
  a warning instead, as the entry below on inputs without a watermark of their own describes, and
  a full outer join with a watermark on one input only already fails when it starts. A
  new query in which an operator that drops late rows follows a join whose only time ranges on an
  input are of these two kinds fails too, as described above for an input whose state is never
  evicted. To run such a query, add a time range such as
  `leftTime > rightTime - INTERVAL 5 SECONDS`, or a watermark in the join keys. An inner or left
  semi join with only such conditions keeps every row in its state. Queries restarted from
  checkpoints written by earlier Spark versions keep their previous behavior.
- Since Spark 4.5, a stream-stream join evicts the state of an input without a watermark of its
  own, when the join keys have no watermark, by a TIMESTAMP column of that input that the join
  condition bounds by the other input's watermark. For example, in
  `leftTime BETWEEN rightTime - INTERVAL 5 SECONDS AND rightTime + INTERVAL 5 SECONDS` with a
  watermark only on `rightTime`, the left input is evicted by `leftTime`, and a left outer join
  emits a left row without a match once the right watermark passes the row's time plus 5 seconds.
  Earlier versions never
  evicted such an input, so its state grew without limit and an outer join never emitted its
  unmatched rows.
  - Inexact bounds: where the condition bounds the column only through a cast to a number that
    can round, or through whole days added in a time zone with daylight saving, the cutoff is
    lowered by the most that the bound can be off, so the join keeps every row that a later row
    of the other input can still match. Spark adds the whole days of any interval of a day or
    more, `INTERVAL 24 HOURS` included, in the session time zone, so the cutoff through it is
    lowered by that zone's range of UTC offsets: an hour in America/Los_Angeles, and nothing in a
    zone with a fixed offset such as UTC.
  - Inputs that are not evicted: an outer join that emits the unmatched rows of an input without
    a watermark of its own, which state eviction never removes although the other input has a
    watermark, logs a warning at its first micro-batch, as it never emits those rows. Bound a
    TIMESTAMP column of that input by the other input's watermark with a range condition whose
    bound rises with the watermark, or add a watermark to that input.
  - Restarted queries: a query restarted from a checkpoint of an earlier version keeps never
    evicting such an input, in every micro-batch, and logs the same warning for an outer join;
    start it from a new checkpoint to use the new eviction.
  - Cost: every state format reads every row of such an input's state in each micro-batch to evict
    it. State formats 1 to 3 test each stored row, and state format 4 keeps such an input's state
    out of its index and scans its whole state. Inner and left semi joins, which earlier versions
    never evicted, now pay that cost for bounded state.
  - Cost, extra micro-batches: after a micro-batch that advances the watermark, the join runs one
    more micro-batch without new data to evict by the new watermark, so a join of this kind can run
    up to about twice as many micro-batches. Each of the extra ones plans the query, writes its
    logs and loads and commits the state of every partition. Setting
    `spark.sql.streaming.noDataMicroBatches.enabled` to `false` skips micro-batches without new
    data for the whole query, so the join evicts its state, and emits the outer join rows that the
    eviction gives, only in the next micro-batch with data.
  - Cost, state format 4: such an input's rows are stored in random buckets, so one stored entry
    holds rows of every time, and an eviction rewrites the kept rows of each entry that loses a
    row. For a key that gains many rows in every micro-batch, nearly all kept rows are written
    again in each micro-batch, so an eviction micro-batch can write many times what a micro-batch
    with data writes; a key with fewer rows than buckets rewrites little.

- Since Spark 4.5, in a new streaming query, the optimizer no longer pushes a stream-stream left
  semi join below a streaming aggregation. Earlier, it pushed the join down in each micro-batch in
  which the right input of the join was small enough to broadcast, for example because its source
  had no data in that micro-batch, so the stateful operators changed between micro-batches and the
  query could fail with `CANNOT_LOAD_STATE_STORE`. Queries restarted from existing checkpoints keep
  the plan rules of the Spark version that wrote them, so a query that failed this way keeps
  failing after the upgrade; start it from a new checkpoint.

- Since Spark 4.5, `array_agg`, `collect_list` and `collect_set` with `RESPECT NULLS`, `any_value`
  without `IGNORE NULLS`, and user-defined and DataSource V2 aggregate functions see only the rows
  of their pivot value in a `PIVOT` clause or `Dataset.groupBy(...).pivot(...)` where some
  aggregate returns a value that is not numeric or boolean. A streaming aggregation restarted from
  a checkpoint written by an earlier version keeps the `NULL`s of other pivot values that its state
  already holds and stops adding new ones. So for groups already in its state, `array_agg`,
  `collect_list`, and user-defined and DataSource V2 aggregate functions that use their `NULL`
  inputs can return results that match neither the previous nor the new behavior, while
  `collect_set` and `any_value` return either the previous or the new result. To keep the previous
  behavior, set `spark.sql.legacy.pivot.keepNullsOfOtherPivotValues` to `true` before analyzing
  the query on each restart; to drop the old `NULL`s, use a new checkpoint location.

## Upgrading from Structured Streaming 4.3 to 4.4

- Since Spark 4.4, a comparison of two decimals, or of an integral and a decimal, whose least common type needs more than 38 digits compares the original values exactly instead of rounding one of them to that type (see the [SQL migration guide](../sql-migration-guide.html#upgrading-from-spark-sql-43-to-44)). A stream-stream join whose equality compares such operands, such as `DECIMAL(38, 6)` and `DECIMAL(38, 3)`, or `BIGINT` and `DECIMAL(38, 20)`, keeps its join key, the operand rounded to the common type, so it restarts from a checkpoint written by an earlier version. So does a join whose condition holds an `IN` list with a value from one side and items from the other. After the restart, rows that the join stored before it match only the rows whose values are exactly equal: a stored `1.0005` no longer joins a new `1.001`.

- Since Spark 4.4, in a new streaming query, a watermark defined on a window column, such as
  `df.select(window($"time", "10 minutes").as("w")).withWatermark("w", "10 minutes")`, tracks the
  end of the window, and `dropDuplicatesWithinWatermark` keeps a key until the end of its window
  plus the delay. The end of the window is the first field named `end`; `withWatermark` requires it
  to be a timestamp for a struct column. State eviction also reads that field instead of the second
  field of the struct. The watermark and expiry previously used the internal layout of the window
  struct instead of its end. That gave a meaningless time near 1970, so the watermark and event time
  statistics in `StreamingQueryProgress` stayed near 1970: state was not evicted, append mode
  aggregations did not emit, and late rows were not dropped. For `dropDuplicatesWithinWatermark` on
  a window column derived from a watermarked timestamp column, keys were removed at the end of each
  micro-batch, so duplicates in later micro-batches were emitted; they are now dropped. With
  stream-stream join state format 4, a row whose `end` is NULL is now kept, as formats 2 and 3 do.
  Previously, format 4 could index it at time 0 and evict it in the micro-batch that stored it.
  `dropDuplicatesWithinWatermark` never removes a key that it first stores from a row whose window
  is not NULL but whose `end` is NULL: every later row with that key is dropped, even one whose
  `end` is not NULL, and the key stays in state. Spark 4.3 kept such a key too when the window
  column itself was watermarked. For a struct that `transformWithState` sets as the event time
  column, Spark 4.3 removed every key at the end of a micro-batch once the watermark had advanced.
  With the `max` multiple watermark policy and another watermarked input, the window input's
  watermark now counts. The global watermark can move ahead, so more rows of the other inputs can
  be dropped as late. The shift is at most the window length only when the inputs have the same
  delay and latest event time.
  A query restarted from a checkpoint written before Spark 4.4 keeps every earlier behavior
  described above, because its state was written with the earlier read. For example, a watermark
  on the window column itself stays near 1970, and `dropDuplicatesWithinWatermark` on a window
  column derived from a watermarked timestamp column still emits duplicates in later
  micro-batches. No configuration changes this: to get the fix, run the query from a new
  checkpoint. Do not restart, on an earlier version, a checkpoint of a query started on Spark 4.4
  or later: that version reads the window struct the earlier way against the advanced watermark,
  so the query can stop advancing its watermark, drop rows that are not late, miss stream-stream
  join matches and emit duplicates.

- Since Spark 4.4, streaming queries using `EXCEPT` with a streaming left input are rejected
  because their optimizer rewrites introduce streaming aggregations after the initial
  unsupported-operation checks. Existing queries can still restart from their persistent
  checkpoints using the compatibility value recorded in the offset log.

- Since Spark 4.4, `DataStreamWriter.toTable` writes to an existing V1 table with the partitioning
  of the table. A query whose `partitionBy` does not match the partitioning of the table, including
  the order of the columns, fails to start. A query that already committed files to the table in
  another layout, for example without `partitionBy` to a partitioned table, fails to start with
  `STREAMING_FILE_SINK_PARTITIONING_MISMATCH`. As a result, such existing queries fail to restart.
  To recover, write to a new table location with a new checkpoint location, or rewrite the
  committed files with the partition columns of the table. As an exception, if the catalog does not
  have the schema of the table, as for Delta Lake tables, Spark does not compare `partitionBy` with
  the partitioning of the table and passes `partitionBy` to the data source.

- Since Spark 4.4, a DataFrame as-of join with a streaming left side, such as PySpark
  `DataFrame._joinAsOf` on a streaming DataFrame, runs with the stateless sort-merge as-of join.
  Previously, its rewrite added a streaming aggregation and a stream-stream join. Without a
  watermark, such a query failed at its first micro-batch. With a watermark on the as-of column, it
  ran, but held back rows for the watermark, dropped late rows, and never emitted some rows, such as
  the unmatched rows of a left join. Now it emits each row in the micro-batch that reads the row,
  including late rows. As a result, such a query with a watermark that was started before Spark 4.4
  fails to restart from its checkpoint with
  `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`. To recover, use a new checkpoint
  location. To restart it from that checkpoint instead, set
  `spark.sql.legacy.asOfJoin.rewriteStreamingLeftToSubquery` to `true` before building the query on
  every restart, since the checkpoint does not record it. A new query does not need it. The join
  keys are also checked during analysis as for the sort-merge as-of join. For example, a key that
  does not reference its own input fails with `AS_OF_JOIN.KEY_REFERENCE`.

- Since Spark 4.4, a DataFrame as-of join on column names, such as PySpark `DataFrame._joinAsOf`
  with `on` set to column names, returns one column per name when both of its sides are batch
  DataFrames. A join with a streaming side keeps the key column of both sides, as before. When a
  streaming query restarts from a checkpoint of an earlier version, a batch join used inside it,
  such as the static side of a stream-static join on a condition or a cross join, gets both key
  columns back where a deduplication of the query, such as `dropDuplicates()`, keeps them in its
  state, so the state of the query keeps its schema. The output of the query keeps the columns of
  the DataFrame. The key columns reach the stateful step only up to the first step with its own
  column list, such as `select`, `withColumn`, `drop`, `withColumnRenamed`, `toDF`, `selectExpr`
  or a regular join on column names. A stream-stream join above the join can still store its rows
  with one key column. When two steps above the join, one above the other, each name a key of the
  right side through the right DataFrame, such as two filters on `quotes("sym")` where `quotes` is
  the right DataFrame, or one on `quotes("sym")` and one above it on `quotes("ex")`, the join still
  keeps one column for the key that the upper step names. When one batch join on column names in
  the query is under a union, `INTERSECT`, `EXCEPT` or CTE, no join in the query gets both key
  columns back. In these cases an existing query whose state holds the key columns of the join
  fails to restart with a state schema error such as `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To
  recover, set
  `spark.sql.legacy.asOfJoin.keepBothUsingColumns` to `true` before building the query, or use a
  new checkpoint location. The config is read when the DataFrame is built. A new query also
  records the value it starts with in its checkpoint, and when that value is `true`, the query
  start gives the key columns back where a deduplication keeps them. The config helps with a
  checkpoint of an earlier version, or one written with the config on. With a checkpoint that
  Spark 4.4 wrote with the config off, a DataFrame built with the config keeps both key columns,
  so a query whose state holds the key columns of the join fails to restart with a state schema
  error such as `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`, and any other query restarts with the
  output of the DataFrame as built. A restarted query keeps the value of the config from its
  checkpoint, also in the session of its `foreachBatch` function. A positional rename with `toDF`
  that lists both key columns of a batch join fails with `ASSIGNMENT_ARITY_MISMATCH` when the
  DataFrame is built, before the query starts. To fix it, set the config before building the
  DataFrame, or list the columns of the new output.

- Since Spark 4.4, a column derived from a typed Scala UDF with a primitive parameter is nullable
  when the input of the parameter can be null, as the UDF returns NULL for a NULL input.
  Previously, some of these columns, for example the output of a generator such as `explode` over
  an array of the UDF results, were non-nullable. As a result, an existing query started before
  Spark 4.3 that keeps such a column in its state, for example as a grouping key of a streaming
  aggregation, fails to restart with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To recover, use a new
  checkpoint location, or set `spark.sql.streaming.stateStore.stateSchemaCheck` to `false`. Note
  that the state of such a query can hold wrong keys, such as `-1` or `0`, for NULL inputs. The
  same holds for a query started on Spark 4.3 or later, which restarts and then puts new NULL
  inputs under a separate NULL key. To drop such keys, use a new checkpoint location.

- Since Spark 4.4, a column that `unpivot` (or `melt`) or `groupingSets` of the Dataset API
  computes from a column that an outer join makes nullable, for example the value column of
  `unpivot`, is nullable. Previously, such a column was non-nullable and returned a wrong value,
  such as `-1` or `0`, instead of NULL. As a result, an existing query started before Spark 4.3
  that keeps such a column in its state, for example as a grouping key of a streaming aggregation,
  fails to restart with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To recover, use a new checkpoint
  location, or set `spark.sql.streaming.stateStore.stateSchemaCheck` to `false`. Note that the
  state of such a query can hold the wrong keys. The same holds for a query started on Spark 4.3 or
  later, which restarts and then puts new NULL values under a separate NULL key. To drop such keys,
  use a new checkpoint location.

- Since Spark 4.4, a struct field, an array element, or a map value that `unpivot` (or `melt`),
  `rollup`, `cube`, or `groupingSets` of the Dataset API computes from a column that an outer join
  makes nullable, for example the field of a struct value of `unpivot`, is nullable. Previously,
  it was non-nullable and returned a wrong value, such as `0`, instead of NULL. As a result, an
  existing query started before Spark 4.3 that keeps such a struct, array, or map in its state, for
  example as a grouping key of a streaming aggregation, fails to restart with
  `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To recover, use a new checkpoint location, or set
  `spark.sql.streaming.stateStore.stateSchemaCheck` to `false`. Note that the state of such a query
  can hold the wrong keys.

- Since Spark 4.4, the output column of a generator such as `explode` in the Dataset API, or a
  struct field or an array element in it, is nullable when the input of the generator is computed
  from a column that an outer join makes nullable, for example `explode(array(right("b")))` or
  `explode(array(struct(right("b").as("x"))))` after a left outer join with `right`. Previously,
  it was non-nullable and returned a wrong value, such as `-1` or `0`, instead of NULL. As a
  result, an existing query started before Spark 4.3 that keeps such a value in its state, for
  example as a grouping key of a streaming aggregation, fails to restart with
  `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. To recover, use a new checkpoint location, or set
  `spark.sql.streaming.stateStore.stateSchemaCheck` to `false`. Note that the state of such a
  query can hold the wrong keys. The same holds for a query started on Spark 4.3 or later, which
  restarts and then puts new NULL values under a separate NULL key. To drop such keys, use a new
  checkpoint location.

- Since Spark 4.4, a stream-stream join with state format version 4
  (`spark.sql.streaming.join.stateFormatVersion` set to 4) fails to restart with
  `STREAM_STREAM_JOIN_STATE_ORDER_CHANGED` when its watermark changed in a way that orders the
  state of an input differently. State format version 4 stores each row under the value of the
  first watermarked join key, else of the input's event time, else a random bucket, so after
  such a change the restarted query looked up and evicted the stored rows by the wrong values:
  it could miss matches, and an outer join could never emit a stored row with NULLs. When the
  restarted query orders each input by a join key or an event time, the restart fails if an
  input's order differs from the previous run's. When a join key carries a watermark, the first
  such key, looking at the left input's join keys before the right input's, orders both inputs,
  so the restart fails when:
  - that join key is at another position than in the previous run, or only one of the two runs
    has one, as when the watermark moved onto a join key while none carried one, moved off the
    only join key that carried one, or was removed from the join key that ordered both inputs
    while the other input's watermark is on a join key at another position;
  - neither run has such a join key, and the watermark moved to another column of an input or
    was added to an input, including one whose watermark an earlier restart removed.

  A watermark change that keeps the order of both inputs runs, such as moving the watermark of
  one input between columns that are not join keys while the same watermarked join key orders
  both inputs in both runs.

  This also holds for a query that reads no stored row by its timestamp, such as an inner join
  whose condition bounds no event time, and for a restart that only switches a join key between
  a reference to the watermarked column taken before `withWatermark` and one taken after it,
  which moves the order between that join key and the event time, although both restarts would
  read the stored rows correctly. To run the query, revert the change or start the changed query
  from a new checkpoint.

  These restarts still run: a change of the watermark delay; a renamed watermarked column;
  any other removal of the watermark from an input; and any watermark change of one input while
  the other input has no watermark and no join key carries one. In the last two, unless a
  watermarked join key still orders both inputs, neither input is then evicted or probed by a
  range, and the query reads every stored row of a key of either input. A restart with
  `spark.sql.streaming.stateStore.stateSchemaCheck` set to `false` is not checked either. It
  records its order, and once it commits a micro-batch, the next restart is compared with that
  order, so any row stored under the earlier order is then read by the new order. Nor is a
  restart that re-runs a first micro-batch that an earlier run never wrote to the commit log:
  if that earlier attempt already stored the join's state and the sink skips the batch that it
  already wrote, as the file sink does, the restarted query reads that state by its new order.
  Keep the watermark unchanged when restarting a query whose last run stopped before it committed
  its first micro-batch.

  A checkpoint written by an earlier version records no order, so the check reads the
  watermarks of the query's first run from its state schema, if it can read the schema where
  the checkpoint records it. A restart that orders each input by a join key or an event time fails
  when that order differs from the one those watermarks give, and one that restores them runs
  without a check against the rows that later runs stored. The check does
  not decide, and the restart runs as before, when it cannot read that schema, or when a join
  key refers to a watermarked column as it was before `withWatermark`. If any earlier
  run of such a checkpoint changed the watermark, including a first attempt that never
  committed, start the query from a new checkpoint.

## Upgrading from Structured Streaming 4.2 to 4.3

- Since Spark 4.3, in Spark Connect the DataFrame passed to a Python `foreachBatch` function is bound to the streaming query's own session, a clone of the session that started the query, matching classic `foreachBatch`. This runs the batch under the configuration the streaming engine pins on the clone rather than the root session's. As a result, the batch DataFrame can no longer be combined with the root session inside the function: a temporary view created from it is not visible to the root session, referencing it from `spark.sql` on the root session fails with `DATAFRAME_NOT_FOUND`, and joining it with a DataFrame captured from the root session fails with `SESSION_NOT_SAME`. Run such work through the batch DataFrame's own session (`batch_df.sparkSession`) instead, and pass results out through a table or a global temporary view rather than a session-local temporary view. To restore the previous behavior, set `spark.sql.connect.streaming.foreachBatch.useClonedSession` to `false`.

- Since Spark 4.3, a streaming query with a file stream sink validates its partition columns at
  start like batch file writes. The query fails with `INVALID_PARTITION_COLUMN_DATA_TYPE` if a
  partition column has a type such as `ARRAY`, `MAP`, `STRUCT`, or a string with a non-default
  collation like `UTF8_LCASE`, with `COLUMN_ALREADY_EXISTS` if the partition columns are
  duplicated, and with `ALL_PARTITION_COLUMNS_NOT_ALLOWED` if all columns are partition columns.
  As a result, existing queries with such partition columns fail to restart. For the first case,
  change the type of the partition column without renaming it to keep the directory layout. For
  the other cases, change the partition columns and use a new checkpoint location and output path.

## Upgrading from Structured Streaming 4.1 to 4.2

- Since Spark 4.2, restarting a streaming query from a checkpoint whose metadata file is missing while the offset or commit logs contain data fails with `STREAMING_CHECKPOINT_MISSING_METADATA_FILE`, instead of silently generating a new query ID (which can duplicate data in exactly-once sinks). Restore the metadata file or use a new checkpoint location. To restore the previous behavior, set `spark.sql.streaming.checkpoint.verifyMetadataExists.enabled` to `false`. (See [SPARK-55058](https://issues.apache.org/jira/browse/SPARK-55058) for more details.)

## Upgrading from Structured Streaming 4.0 to 4.1

- Since Spark 4.1, AQE is supported for stateless workloads, and it could affect the behavior of the query after upgrade (especially since AQE is turned on by default). In general, it helps to achieve better performance including resolution of skewed partition, but you can turn off AQE via changing `spark.sql.adaptive.streaming.stateless.enabled` to `false` to restore the behavior if you see regression.

## Upgrading from Structured Streaming 3.5 to 4.0

- Since Spark 4.0, Spark falls back to single batch execution if any source in the query does not support `Trigger.AvailableNow`. This is to avoid any possible correctness, duplication, and dataloss issue due to incompatibility between source and wrapper implementation. (See [SPARK-45178](https://issues.apache.org/jira/browse/SPARK-45178) for more details.)
- Since Spark 4.0, new configuration `spark.sql.streaming.ratioExtraSpaceAllowedInCheckpoint` (default: `0.3`) controls the amount of additional space allowed in the checkpoint directory to store stale version files for batch deletion inside maintenance task. This is to amortize the cost of listing in cloud store. Setting this to `0` defaults to the old behavior. (See [SPARK-48931](https://issues.apache.org/jira/browse/SPARK-48931) for more details.)
- Since Spark 4.0, when relative path is used to output data in `DataStreamWriter` the resolution to absolute path is done in the Spark Driver and is not deferred to Spark Executor. This is to make Structured Streaming behavior similar to DataFrame API (`DataFrameWriter`). (See [SPARK-50854](https://issues.apache.org/jira/browse/SPARK-50854) for more details.)

## Upgrading from Structured Streaming 3.3 to 3.4

- Since Spark 3.4, `Trigger.Once` is deprecated, and users are encouraged to migrate from `Trigger.Once` to `Trigger.AvailableNow`. Please refer [SPARK-39805](https://issues.apache.org/jira/browse/SPARK-39805) for more details.

- Since Spark 3.4, the default value of configuration for Kafka offset fetching (`spark.sql.streaming.kafka.useDeprecatedOffsetFetching`) is changed from `true` to `false`. The default no longer relies consumer group based scheduling, which affect the required ACL. For further details please see [Structured Streaming Kafka Integration](structured-streaming-kafka-integration.html#offset-fetching).

## Upgrading from Structured Streaming 3.2 to 3.3

- Since Spark 3.3, all stateful operators require hash partitioning with exact grouping keys. In previous versions, all stateful operators except stream-stream join require loose partitioning criteria which opens the possibility on correctness issue. (See [SPARK-38204](https://issues.apache.org/jira/browse/SPARK-38204) for more details.) To ensure backward compatibility, we retain the old behavior with the checkpoint built from older versions.

## Upgrading from Structured Streaming 3.0 to 3.1

- In Spark 3.0 and before, for the queries that have stateful operation which can emit rows older than the current watermark plus allowed late record delay, which are "late rows" in downstream stateful operations and these rows can be discarded, Spark only prints a warning message. Since Spark 3.1, Spark will check for such queries with possible correctness issue and throw AnalysisException for it by default. For the users who understand the possible risk of correctness issue and still decide to run the query, please disable this check by setting the config `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false. This config was deprecated in Spark 4.5 and removed in Spark 5.0, and such queries always fail unless all streaming unsupported-operation checks are turned off with `spark.sql.streaming.unsupportedOperationCheck`.

- In Spark 3.0 and before Spark uses `KafkaConsumer` for offset fetching which could cause infinite wait in the driver.
  In Spark 3.1 a new configuration option added `spark.sql.streaming.kafka.useDeprecatedOffsetFetching` (default: `true`)
  which could be set to `false` allowing Spark to use new offset fetching mechanism using `AdminClient`.
  For further details please see [Structured Streaming Kafka Integration](structured-streaming-kafka-integration.html#offset-fetching).

## Upgrading from Structured Streaming 2.4 to 3.0

- In Spark 3.0, Structured Streaming forces the source schema into nullable when file-based datasources such as text, json, csv, parquet and orc are used via `spark.readStream(...)`. Previously, it respected the nullability in source schema; however, it caused issues tricky to debug with NPE. To restore the previous behavior, set `spark.sql.streaming.fileSource.schema.forceNullable` to `false`.

- Spark 3.0 fixes the correctness issue on Stream-stream outer join, which changes the schema of state. (See [SPARK-26154](https://issues.apache.org/jira/browse/SPARK-26154) for more details). If you start your query from checkpoint constructed from Spark 2.x which uses stream-stream outer join, Spark 3.0 fails the query. To recalculate outputs, discard the checkpoint and replay previous inputs.

- In Spark 3.0, the deprecated class `org.apache.spark.sql.streaming.ProcessingTime` has been removed. Use `org.apache.spark.sql.streaming.Trigger.ProcessingTime` instead. Likewise, `org.apache.spark.sql.execution.streaming.continuous.ContinuousTrigger` has been removed in favor of `Trigger.Continuous`, and `org.apache.spark.sql.execution.streaming.OneTimeTrigger` has been hidden in favor of `Trigger.Once`.
