---
layout: global
title: "Migration Guide: Structured Streaming"
displayTitle: "Migration Guide: Structured Streaming"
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

- In Spark 3.0 and before, for the queries that have stateful operation which can emit rows older than the current watermark plus allowed late record delay, which are "late rows" in downstream stateful operations and these rows can be discarded, Spark only prints a warning message. Since Spark 3.1, Spark will check for such queries with possible correctness issue and throw AnalysisException for it by default. For the users who understand the possible risk of correctness issue and still decide to run the query, please disable this check by setting the config `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false.

- In Spark 3.0 and before Spark uses `KafkaConsumer` for offset fetching which could cause infinite wait in the driver.
  In Spark 3.1 a new configuration option added `spark.sql.streaming.kafka.useDeprecatedOffsetFetching` (default: `true`)
  which could be set to `false` allowing Spark to use new offset fetching mechanism using `AdminClient`.
  For further details please see [Structured Streaming Kafka Integration](structured-streaming-kafka-integration.html#offset-fetching).

## Upgrading from Structured Streaming 2.4 to 3.0

- In Spark 3.0, Structured Streaming forces the source schema into nullable when file-based datasources such as text, json, csv, parquet and orc are used via `spark.readStream(...)`. Previously, it respected the nullability in source schema; however, it caused issues tricky to debug with NPE. To restore the previous behavior, set `spark.sql.streaming.fileSource.schema.forceNullable` to `false`.

- Spark 3.0 fixes the correctness issue on Stream-stream outer join, which changes the schema of state. (See [SPARK-26154](https://issues.apache.org/jira/browse/SPARK-26154) for more details). If you start your query from checkpoint constructed from Spark 2.x which uses stream-stream outer join, Spark 3.0 fails the query. To recalculate outputs, discard the checkpoint and replay previous inputs.

- In Spark 3.0, the deprecated class `org.apache.spark.sql.streaming.ProcessingTime` has been removed. Use `org.apache.spark.sql.streaming.Trigger.ProcessingTime` instead. Likewise, `org.apache.spark.sql.execution.streaming.continuous.ContinuousTrigger` has been removed in favor of `Trigger.Continuous`, and `org.apache.spark.sql.execution.streaming.OneTimeTrigger` has been hidden in favor of `Trigger.Once`.
