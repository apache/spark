---
layout: global
title: Performance Tuning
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

Spark offers many techniques for tuning the performance of DataFrame or SQL workloads. Those techniques, broadly speaking, include caching data, altering how datasets are partitioned, selecting the optimal join strategy, and providing the optimizer with additional information it can use to build more efficient execution plans.

* Table of contents
{:toc}

## Caching Data

Spark SQL can cache tables using an in-memory columnar format by calling `spark.catalog.cacheTable("tableName")` or `dataFrame.cache()`.
Then Spark SQL will scan only required columns and will automatically tune compression to minimize
memory usage and GC pressure. You can call `spark.catalog.uncacheTable("tableName")` or `dataFrame.unpersist()` to remove the table from memory.

To check whether a specific table or view is cached, use `spark.catalog.isCached("tableName")`. To inspect the storage level of an arbitrary `Dataset`, read its `storageLevel` property, which returns `StorageLevel.NONE` when the data is not currently cached. For an overview of everything persisted in the running application, including data cached directly via `Dataset.cache()`, use the [Storage tab](web-ui.html#storage-tab) of the web UI, which shows the storage levels, sizes and partitions of each persisted relation once an action has materialized it.

Spark supports two cache formats:
- **Default cache format**: The standard in-memory columnar cache (used by default).
- **Arrow cache format**: An Apache Arrow-based cache that can improve read performance for columnar workloads and enables Arrow ecosystem interoperability. See [Arrow Cache Format documentation](sql-arrow-cache-format.html) for details and configuration.

Configuration of in-memory caching can be done via `spark.conf.set` or by running
`SET key=value` commands using SQL.

<table class="spark-config">
<thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
<tr>
  <td><code>spark.sql.inMemoryColumnarStorage.compressed</code></td>
  <td>true</td>
  <td>
    When set to true, Spark SQL will automatically select a compression codec for each column based
    on statistics of the data.
  </td>
  <td>1.0.1</td>
</tr>
<tr>
  <td><code>spark.sql.inMemoryColumnarStorage.batchSize</code></td>
  <td>10000</td>
  <td>
    Controls the size of batches for columnar caching. Larger batch sizes can improve memory utilization
    and compression, but risk OOMs when caching data.
  </td>
  <td>1.1.1</td>
</tr>
</table>

## Tuning Partitions

<table class="spark-config">
  <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
  <tr>
    <td><code>spark.sql.files.maxPartitionBytes</code></td>
    <td>134217728 (128 MB)</td>
    <td>
      The maximum number of bytes to pack into a single partition when reading files.
      This configuration is effective only when using file-based sources such as Parquet, JSON and ORC.
    </td>
    <td>2.0.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.files.openCostInBytes</code></td>
    <td>4194304 (4 MB)</td>
    <td>
      The estimated cost to open a file, measured by the number of bytes that could be scanned in the same
      time. This is used when putting multiple files into a partition. It is better to over-estimate,
      then the partitions with small files will be faster than partitions with bigger files (which is
      scheduled first). This configuration is effective only when using file-based sources such as Parquet,
      JSON and ORC.
    </td>
    <td>2.0.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.files.minPartitionNum</code></td>
    <td>Default Parallelism</td>
    <td>
      The suggested (not guaranteed) minimum number of split file partitions. If not set, the default
      value is <code>spark.sql.leafNodeDefaultParallelism</code>. This configuration is effective only when using file-based
      sources such as Parquet, JSON and ORC.
    </td>
    <td>3.1.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.files.maxPartitionNum</code></td>
    <td>None</td>
    <td>
      The suggested (not guaranteed) maximum number of split file partitions. If it is set,
      Spark will rescale each partition to make the number of partitions close to this
      value if the initial number of partitions exceeds this value. This configuration is
      effective only when using file-based sources such as Parquet, JSON and ORC.
    </td>
    <td>3.5.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.shuffle.partitions</code></td>
    <td>200</td>
    <td>
      Configures the number of partitions to use when shuffling data for joins or aggregations.
    </td>
    <td>1.1.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.sources.parallelPartitionDiscovery.threshold</code></td>
    <td>32</td>
    <td>
      Configures the threshold to enable parallel listing for job input paths. If the number of
      input paths is larger than this threshold, Spark will list the files by using Spark distributed job.
      Otherwise, it will fallback to sequential listing. This configuration is only effective when
      using file-based data sources such as Parquet, ORC and JSON.
    </td>
    <td>1.5.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.sources.parallelPartitionDiscovery.parallelism</code></td>
    <td>10000</td>
    <td>
      Configures the maximum listing parallelism for job input paths. In case the number of input
      paths is larger than this value, it will be throttled down to use this value. This configuration is only effective when using file-based data sources such as Parquet, ORC
      and JSON.
    </td>
    <td>2.1.1</td>
  </tr>
</table>

### Coalesce Hints

Coalesce hints allow Spark SQL users to control the number of output files just like
`coalesce`, `repartition` and `repartitionByRange` in the Dataset API, they can be used for performance
tuning and reducing the number of output files. The "COALESCE" hint only has a partition number as a
parameter. The "REPARTITION" hint has a partition number, columns, or both/neither of them as parameters.
The "REPARTITION_BY_RANGE" hint must have column names and a partition number is optional. The "REBALANCE"
hint has an initial partition number, columns, or both/neither of them as parameters. The "REBALANCE_BY_SIZE"
hint requires an advisory partition size, optionally followed by columns.

```sql
SELECT /*+ COALESCE(3) */ * FROM t;
SELECT /*+ REPARTITION(3) */ * FROM t;
SELECT /*+ REPARTITION(c) */ * FROM t;
SELECT /*+ REPARTITION(3, c) */ * FROM t;
SELECT /*+ REPARTITION */ * FROM t;
SELECT /*+ REPARTITION_BY_RANGE(c) */ * FROM t;
SELECT /*+ REPARTITION_BY_RANGE(3, c) */ * FROM t;
SELECT /*+ REBALANCE */ * FROM t;
SELECT /*+ REBALANCE(3) */ * FROM t;
SELECT /*+ REBALANCE(c) */ * FROM t;
SELECT /*+ REBALANCE(3, c) */ * FROM t;
SELECT /*+ REBALANCE_BY_SIZE(134217728) */ * FROM t;
SELECT /*+ REBALANCE_BY_SIZE(134217728, c) */ * FROM t;
SELECT /*+ REBALANCE_BY_SIZE('128m') */ * FROM t;
SELECT /*+ REBALANCE_BY_SIZE('128m', c) */ * FROM t;
```

For more details please refer to the documentation of [Partitioning Hints](sql-ref-syntax-qry-select-hints.html#partitioning-hints).

## Leveraging Statistics
Apache Spark's ability to choose the best execution plan among many possible options is determined in part by its estimates of how many rows will be output by every node in the execution plan (read, filter, join, etc.). Those estimates in turn are based on statistics that are made available to Spark in one of several ways:

- **Data source**: Statistics that Spark reads directly from the underlying data source, like the counts and min/max values in the metadata of Parquet files. These statistics are maintained by the underlying data source.
- **Catalog**: Statistics that Spark reads from the catalog, like the Hive Metastore. These statistics are collected or updated whenever you run [`ANALYZE TABLE`](sql-ref-syntax-aux-analyze-table.html).
- **Runtime**: Statistics that Spark computes itself as a query is running. This is part of the [adaptive query execution framework](#adaptive-query-execution).

Missing or inaccurate statistics will hinder Spark's ability to select an optimal plan, and may lead to poor query performance. It's helpful then to inspect the statistics available to Spark and the estimates it makes during query planning and execution.

- **Data object statistics**: You can inspect the statistics on a table or column with [`DESCRIBE EXTENDED`](sql-ref-syntax-aux-describe-table.html).
- **Query plan estimates**: You can inspect Spark's cost estimates in the optimized query plan via [`EXPLAIN COST`](sql-ref-syntax-qry-explain.html) or `DataFrame.explain(mode="cost")`.
- **Runtime statistics**: You can inspect these statistics in the [SQL UI](web-ui.html#sql-tab) under the "Details" section as a query is running. Look for `Statistics(..., isRuntime=true)` in the plan.

## Optimizing the Aggregate

### Adaptive Partial Aggregation

A grouping aggregation normally runs in two phases: a partial aggregation before the shuffle and a
final aggregation after it. The partial aggregation is only worthwhile when it actually reduces the
number of rows; when the grouping keys are close to unique it maintains, and possibly spills, an
aggregation map roughly as large as its input while emitting almost as many rows as it consumed.

When adaptive partial aggregation is enabled, hash aggregation measures the compaction ratio (the
number of processed rows divided by the number of keys held in its aggregation maps) at runtime
and, if the partial aggregation is not collapsing enough rows to be worthwhile, stops populating
the aggregation map and passes the remaining rows through as single-row partial aggregation buffers
for the final aggregation to merge. Once pass-through is active the map is frozen and its output
always comes before the passed-through rows: rows that collide with the frozen map are held in a
queue behind it and flushed only after it drains, so a duplicate of a key already in the map still
merges after that key's accumulated rows, keeping an order-sensitive aggregate such as
`first`/`last` consistent with a run that never bypasses. The SQL UI counts the passed-through rows
in `number of pass-through output rows`. They are not timed: `time in aggregation build` covers the
aggregation up to the point where pass-through starts, and preparing the aggregated map for output,
which in a task that has spilled also writes the map to disk and merges it with the spilled data.

The ratio is evaluated periodically, every `minRows` rows, over the rows and keys of the current map
epoch, against `minCompaction`. It is evaluated again right before the aggregation map would spill,
against the larger of `minCompaction` and `minCompactionToSpill`. Keeping the aggregation at that
point means aggregating the rest of the input through spills, which pays off only if that input
keeps repeating keys, so this evaluation measures the recent rows, at least `minRows` and fewer than
twice that many: those processed since the periodic evaluation before last, against the keys they
added. When keys repeat across the input, more of the recent rows find their key already in the map
as it fills, so their ratio climbs above the epoch's; when each key's rows arrive together, the two
ratios match. The recent rows still only show how often keys repeat within the map: with keys spread
evenly over the task, their ratio reflects how much of the task's distinct keys the map holds rather
than how often each key repeats, so at the default threshold the aggregation is kept only when the
map holds about half of the task's keys or more. Before the current map's second periodic
evaluation, or with `minRows` set to `0`, the evaluation measures the whole map epoch instead, whose
ratio is lower because an epoch's early rows add most of its keys, so it passes through more
readily. If the ratio is below the threshold, the map is not spilled and the rest of the input is
passed through. In a task that has already spilled, the frozen map is still written out and merged
with the spilled data at the end, but no later epoch spills. Because pass-through cannot be
reversed, the evaluation before a spill also waits until the current map has processed `minRows`
rows, so a map that fills sooner spills as usual instead of committing the task on a small sample.

Once triggered, pass-through is not reversed for the rest of the task, so a skewed prefix biases the
outcome in either direction. A favorable prefix can mask a later distinct-heavy tail, keeping the
aggregation on until a spill restarts the accounting; conversely, a distinct-heavy prefix can trip
the pass-through early and keep it tripped even where the rest of the input would aggregate well. To
catch the former without waiting for a spill, raise `minCompaction` so the cumulative ratio trips
the threshold on a weaker late turn (a higher threshold also bypasses more readily on other inputs).
To avoid committing the task to pass-through on the latter, raise `minRows` so the evaluations start
later, or, when the task commits at the evaluation before a spill, lower `minCompactionToSpill`.
Raising `minRows` helps there only past the number of rows the map takes to fill, and also widens
the sample of recent rows that the evaluation before a spill measures. Lowering
`minCompactionToSpill` also keeps aggregating keys that repeat across a task whose map holds well
under half of them; whether that pays off depends on how the cost of spilling the rest of the input
compares with shuffling it. Pass-through also streams the later rows of keys the frozen map holds,
so with a few hot keys each of them reaches the final aggregation row by row, on the one reducer
that key hashes to. When one or two keys, such as a NULL or default value, hold a large share of the
rows over many distinct ones, that reducer can receive a large share of all rows; setting
`minCompactionToSpill` to `minCompaction` or below keeps such inputs aggregating through spills.

<table class="spark-config">
  <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
  <tr>
    <td><code>spark.sql.execution.aggregate.adaptivePartialAggregation.enabled</code></td>
    <td>false</td>
    <td>
      When true, hash aggregation adaptively bypasses the pre-shuffle partial aggregation at runtime
      when it observes that the partial aggregation is not reducing the number of rows enough to be
      worthwhile. This applies only to hash aggregation with grouping keys.
    </td>
    <td>4.4.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.execution.aggregate.adaptivePartialAggregation.minRows</code></td>
    <td>100000</td>
    <td>
      The number of rows between periodic compaction-ratio evaluations. The ratio is also evaluated
      when the aggregation map is about to spill, but only once the current map has processed at
      least this many rows, and over the rows since the periodic evaluation before last, so this
      also sets how many recent rows that evaluation measures: at least this many and fewer than
      twice that, or the whole map epoch when the map fills before its second periodic evaluation.
      Setting this to <code>0</code> disables the periodic evaluation, leaving only the evaluation
      when the map is about to spill, which then measures the whole map epoch. A larger value also
      delays the evaluations, so when one of them trips pass-through the frozen map tends to hold
      more rows; the frozen map stays resident until its output is drained, so a larger value raises
      that transient memory peak.
    </td>
    <td>4.4.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.execution.aggregate.adaptivePartialAggregation.minCompaction</code></td>
    <td>1.05</td>
    <td>
      The minimum compaction ratio required to keep the partial aggregation at the periodic
      evaluation. A ratio of 10 means the partial aggregation collapses ten rows into one key; when
      the periodic evaluation finds the ratio below this value the partial aggregation is bypassed
      for the rest of the input. A larger value bypasses more aggressively. The evaluation before a
      spill demands at least this value too.
    </td>
    <td>4.4.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.execution.aggregate.adaptivePartialAggregation.minCompactionToSpill</code></td>
    <td>2.0</td>
    <td>
      The minimum compaction ratio required to keep the partial aggregation when its map is about to
      spill, measured over the rows processed since the periodic evaluation before last, or over the
      whole map epoch before its second periodic evaluation. Keeping the aggregation then means
      aggregating the rest of the input through spills, which pays off only if that input keeps
      repeating keys. With keys spread evenly over the task, the default keeps aggregating only when
      the map holds about half of the task's keys or more. When the ratio is below the larger of
      this value and <code>minCompaction</code>, the map is not spilled and the rest of the input is
      passed through. The evaluation runs only once the current map has processed
      <code>minRows</code> rows.
    </td>
    <td>4.4.0</td>
  </tr>
</table>

## Optimizing the Join Strategy

### Automatically Broadcasting Joins

<table class="spark-config">
  <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
  <tr>
    <td><code>spark.sql.autoBroadcastJoinThreshold</code></td>
    <td>10485760 (10 MB)</td>
    <td>
      Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when
      performing a join. By setting this value to -1, broadcasting can be disabled.
    </td>
    <td>1.1.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.broadcastTimeout</code></td>
    <td>300</td>
    <td>
      <p>
        Timeout in seconds for the broadcast wait time in broadcast joins
      </p>
    </td>
    <td>1.3.0</td>
  </tr>
</table>

### Join Strategy Hints

The join strategy hints, namely `BROADCAST`, `MERGE`, `SHUFFLE_HASH` and `SHUFFLE_REPLICATE_NL`,
instruct Spark to use the hinted strategy on each specified relation when joining them with another
relation. For example, when the `BROADCAST` hint is used on table 't1', broadcast join (either
broadcast hash join or broadcast nested loop join depending on whether there is any equi-join key)
with 't1' as the build side will be prioritized by Spark even if the size of table 't1' suggested
by the statistics is above the configuration `spark.sql.autoBroadcastJoinThreshold`.

When different join strategy hints are specified on both sides of a join, Spark prioritizes the
`BROADCAST` hint over the `MERGE` hint over the `SHUFFLE_HASH` hint over the `SHUFFLE_REPLICATE_NL`
hint. When both sides are specified with the `BROADCAST` hint or the `SHUFFLE_HASH` hint, Spark will
pick the build side based on the join type and the sizes of the relations.

Note that there is no guarantee that Spark will choose the join strategy specified in the hint since
a specific strategy may not support all join types.

<div class="codetabs">
<div data-lang="python" markdown="1">
```python
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show()
```
</div>
<div data-lang="scala" markdown="1">
```scala
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show()
```
</div>
<div data-lang="java" markdown="1">
```java
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show();
```
</div>
<div data-lang="SQL" markdown="1">
```sql
-- We accept BROADCAST, BROADCASTJOIN and MAPJOIN for broadcast hint
SELECT /*+ BROADCAST(r) */ * FROM src s JOIN records r ON s.key = r.key
```
</div>
</div>

For more details please refer to the documentation of [Join Hints](sql-ref-syntax-qry-select-hints.html#join-hints).

## Merging Subplans

Spark merges subplans that return a single row and read the same input, so that input is scanned once instead of once per subplan. The candidates are non-correlated deterministic scalar subqueries and non-grouping aggregates (aggregates without `GROUP BY`). The merged subplan is evaluated once and outputs a single struct, and each original site reads its own field out of that struct. This optimization is enabled by default.

For example, in the following query both subqueries scan `store_sales`:

```sql
SELECT
  (SELECT min(ss_net_paid) FROM store_sales),
  (SELECT max(ss_net_paid) FROM store_sales)
```

They are merged into one aggregate that computes `min` and `max` together, so `store_sales` is read once. In `EXPLAIN` output a merged subplan shows up as a subquery whose single output column is named `mergedValue`, and the sites that share it as `ReusedSubquery`.

Two subplans are merged when their plans match node by node: `Project` lists are unioned, `Aggregate`s must have the same grouping and use the same aggregation implementation (so a `min` is not merged with a `collect_list`), `Filter`s must have the same condition, `Join`s must have the same type, condition and hints, and the leaves must read the same input. A V1 file relation whose rows depend on which columns the read asked for is merged only when both subplans read the same columns of it: `csv`, `json` and `xml`, whose parsers decide what counts as a malformed record from the required schema, and any file relation read with `spark.sql.files.ignoreCorruptFiles` enabled, as a read option or through the configuration, where a failure in a column only one side reads is swallowed together with the rest of that file's rows. `spark.sql.files.ignoreMissingFiles` counts too, not for that reason but because one predicate answers for both. Subplans that differ only in their `WHERE` conditions can be merged as well, by turning each side's condition into a boolean column and giving each side's aggregate expressions a `FILTER (WHERE ...)` clause. That is controlled by the configurations below. Queries that still contain a `WITH` clause when this rule runs (one that was not inlined) are skipped.

On the DataSource V2 read path the requirement that the leaves read the same input is relaxed for a source that declares the `SCAN_MERGING` table capability: two leaves that differ only in their projected columns merge into a single scan reading the union of those columns. Among the built-in file formats Parquet, ORC, text and Avro declare it; a format reaches its V2 read path only when it is removed from `spark.sql.sources.useV1SourceList`. A file table withholds the capability when `spark.sql.files.ignoreCorruptFiles` is true, because a read failure in a column that only the other subplan projects would then be swallowed along with the rest of that file's rows, and when `spark.sql.files.ignoreMissingFiles` is true, to match the strictness predicate the file reader uses.

When only one of the two subplans has a filter, merging is always beneficial, because the unfiltered side reads all the data anyway. This case is on by default, unless the filter has to cross a `Join` to reach the aggregate, which needs the through-join configuration below. When both sides have a filter (the symmetric case), the merged scan filter becomes `OR(f1, f2)`, which is less selective than either original filter and can therefore read more data - for example when the filters prune partitions or Parquet row groups. That is why the symmetric case is disabled by default.

Still, it is worth considering on queries that compute several differently filtered aggregates over the same table, which is a common analytical shape:

```sql
SELECT
  (SELECT avg(ss_net_paid) FROM store_sales WHERE ss_quantity BETWEEN 1 AND 20),
  (SELECT avg(ss_net_paid) FROM store_sales WHERE ss_quantity BETWEEN 21 AND 40)
```

In TPC-DS benchmark runs, enabling symmetric filter propagation made `q9` and `q28` about 3.5x faster, and enabling it together with propagation through joins made `q88` about 7x and `q90` about 2x faster. See [SPARK-40193](https://issues.apache.org/jira/browse/SPARK-40193) and [SPARK-56677](https://issues.apache.org/jira/browse/SPARK-56677) for these measurements. The trade-off depends on the tables: the gain is largest when the differing filters are on columns the data source cannot prune on, and the risk is highest on heavily partitioned or file-pruned tables where the widened filter loses that pruning. Validate it on your own workload before enabling it in production.

<table class="spark-config">
  <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
  <tr>
    <td><code>spark.sql.optimizer.mergeSubplans.filterPropagation.enabled</code></td>
    <td>true</td>
    <td>
      When true, subplans that differ only in their filter conditions can be merged by propagating the filters up to the enclosing non-grouping aggregates. This is the umbrella configuration of the three below: none of them has any effect when this is false. Subplans with the same filter condition are merged regardless of this configuration.
    </td>
    <td>4.2.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.optimizer.mergeSubplans.filterPropagation.symmetricFilterPropagation.enabled</code></td>
    <td>false</td>
    <td>
      When true, two non-grouping aggregate subplans that both have a filter condition can also be merged. Disabled by default because the merged filter is widened to <code>OR(f1, f2)</code>, which may read more data than the two original filters, especially on heavily partitioned or file-pruned tables.
    </td>
    <td>4.2.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.optimizer.mergeSubplans.filterPropagation.throughJoin.enabled</code></td>
    <td>false</td>
    <td>
      When true, filter conditions can also propagate through <code>Join</code> nodes, which lets subplans that differ only in their filter conditions and share a common join be merged. When false, no filter is propagated across a join, not even when only one of the two subplans has a filter. A filter only propagates from the preserved side of the join: the left side of <code>LEFT OUTER</code>/<code>LEFT SEMI</code>/<code>LEFT ANTI</code>, the right side of <code>RIGHT OUTER</code>, or either side of <code>INNER</code>/<code>CROSS</code>. <code>FULL OUTER</code> joins are never eligible. Subplans that differ in their filters typically have a filter on both sides, so this is usually set together with <code>spark.sql.optimizer.mergeSubplans.filterPropagation.symmetricFilterPropagation.enabled</code>.
    </td>
    <td>4.2.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.optimizer.mergeSubplans.filterPropagation.dsv2SymmetricFilterPropagation.enabled</code></td>
    <td>false</td>
    <td>
      When true, two DataSource V2 scans that pushed the same strictly enforced filters but carry different best-effort (post-scan) filters can be merged even when <code>spark.sql.optimizer.mergeSubplans.filterPropagation.symmetricFilterPropagation.enabled</code> is false. In this case widening cannot change the set of rows the scan is required to return, as the strict filters are re-pushed unchanged and the enclosing <code>Filter</code> re-checks the rest above the scan. This applies only to V2 sources that opt in to scan merging with the <code>SCAN_MERGING</code> table capability. For a file source the strictly enforced filters are the partition filters, so this configuration is what lets two scans over the same partitions but with different data filters merge.
    </td>
    <td>4.3.0</td>
  </tr>
</table>

Subplan merging can be turned off entirely by adding the rule to `spark.sql.optimizer.excludedRules`:

```
spark.sql.optimizer.excludedRules=org.apache.spark.sql.execution.planmerging.MergeSubplans
```

Use exactly that name: the rule was called `MergeScalarSubqueries` before Spark 4.2 and sat in a different package before Spark 4.3, and unknown names in `spark.sql.optimizer.excludedRules` are silently ignored, so an older name carried over from a previous version does not turn the rule off. See the [SQL migration guide](sql-migration-guide.html) for the old names.

## Whole-Stage Code Generation

Whole-stage code generation combines operators into generated Java methods. On HotSpot JVMs with
`-XX:+DontCompileHugeMethods` enabled (the default), methods larger than 8000 bytes are not JIT
compiled. Spark logs `Generated method too long to be JIT compiled` when it encounters such a
method.

As an advanced tuning option, consider setting `spark.sql.codegen.hugeMethodLimit` to `8000`.
This internal setting has no compatibility guarantee and may change in future releases. It limits
the bytecode size of a compiled method generated by whole-stage code generation. If a method exceeds
this limit, Spark runs that codegen stage without whole-stage code generation; stages above and
below it can still use generated code. This setting does not change the JVM's JIT compilation limit.

The default, `65535`, is the JVM's maximum valid method size, so this check only takes effect when
the limit is lowered. A method beyond the JVM limit cannot be compiled into a class; compilation
failure is handled separately by `spark.sql.codegen.fallback`.

Compare performance on your workload before retaining a lower limit. Disabling whole-stage code
generation can reduce performance, even when a generated method is too large for HotSpot to JIT
compile.

## Adaptive Query Execution
Adaptive Query Execution (AQE) is an optimization technique in Spark SQL that makes use of the runtime statistics to choose the most efficient query execution plan, which is enabled by default since Apache Spark 3.2.0. Spark SQL can turn on and off AQE by `spark.sql.adaptive.enabled` as an umbrella configuration.

 <table class="spark-config">
   <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
   <tr>
     <td><code>spark.sql.adaptive.enabled</code></td>
     <td>true</td>
     <td>
     When true, enable adaptive query execution, which re-optimizes the query plan in the middle of query execution, based on accurate runtime statistics.
     </td>
     <td>1.6.0</td>
   </tr>
</table>

### Coalescing Post Shuffle Partitions
This feature coalesces the post shuffle partitions based on the map output statistics when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.coalescePartitions.enabled` configurations are true. This feature simplifies the tuning of shuffle partition number when running queries. You do not need to set a proper shuffle partition number to fit your dataset. Spark can pick the proper shuffle partition number at runtime once you set a large enough initial number of shuffle partitions via `spark.sql.adaptive.coalescePartitions.initialPartitionNum` configuration.
 <table class="spark-config">
   <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
   <tr>
     <td><code>spark.sql.adaptive.coalescePartitions.enabled</code></td>
     <td>true</td>
     <td>
       When true and <code>spark.sql.adaptive.enabled</code> is true, Spark will coalesce contiguous shuffle partitions according to the target size (specified by <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code>), to avoid too many small tasks.
     </td>
     <td>3.0.0</td>
   </tr>
   <tr>
     <td><code>spark.sql.adaptive.coalescePartitions.parallelismFirst</code></td>
     <td>true</td>
     <td>
       When true, Spark ignores the target size specified by <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code> (default 64MB) when coalescing contiguous shuffle partitions, and only respects the minimum partition size specified by <code>spark.sql.adaptive.coalescePartitions.minPartitionSize</code> (default 1MB), to maximize the parallelism. This is to avoid performance regressions when enabling adaptive query execution. It's recommended to set this config to false on a busy cluster to make resource utilization more efficient (not many small tasks).
     </td>
     <td>3.2.0</td>
   </tr>
   <tr>
     <td><code>spark.sql.adaptive.coalescePartitions.minPartitionSize</code></td>
     <td>1MB</td>
     <td>
       The minimum size of shuffle partitions after coalescing. This is useful when the target size is ignored during partition coalescing, which is the default case.
     </td>
     <td>3.2.0</td>
   </tr>
   <tr>
     <td><code>spark.sql.adaptive.coalescePartitions.maxReducerPartitionsPerTask</code></td>
     <td>Int.MaxValue</td>
     <td>
       The maximum number of contiguous reducer partitions that may be coalesced into a single task. This limits the reducer-partition fan-in independently of the advisory partition size.
     </td>
     <td>4.3.0</td>
   </tr>
   <tr>
     <td><code>spark.sql.adaptive.coalescePartitions.initialPartitionNum</code></td>
     <td>(none)</td>
     <td>
       The initial number of shuffle partitions before coalescing. If not set, it equals to <code>spark.sql.shuffle.partitions</code>. This configuration only has an effect when <code>spark.sql.adaptive.enabled</code> and <code>spark.sql.adaptive.coalescePartitions.enabled</code> are both enabled.
     </td>
     <td>3.0.0</td>
   </tr>
   <tr>
     <td><code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code></td>
     <td>64 MB</td>
     <td>
       The advisory size in bytes of the shuffle partition during adaptive optimization (when <code>spark.sql.adaptive.enabled</code> is true). It takes effect when Spark coalesces small shuffle partitions or splits skewed shuffle partition.
     </td>
     <td>3.0.0</td>
   </tr>
 </table>

### Splitting skewed shuffle partitions
 <table class="spark-config">
   <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
   <tr>
     <td><code>spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled</code></td>
     <td>true</td>
     <td>
       When true and <code>spark.sql.adaptive.enabled</code> is true, Spark will optimize the skewed shuffle partitions in RebalancePartitions and split them to smaller ones according to the target size (specified by <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code>), to avoid data skew.
     </td>
     <td>3.2.0</td>
   </tr>
   <tr>
     <td><code>spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor</code></td>
     <td>0.2</td>
     <td>
       A partition will be merged during splitting if its size is smaller than this factor multiplying <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code>.
     </td>
     <td>3.3.0</td>
   </tr>
 </table>

### Converting sort-merge join to broadcast join
AQE converts sort-merge join to broadcast hash join when the runtime statistics of any join side are smaller than the adaptive broadcast hash join threshold. This is not as efficient as planning a broadcast hash join in the first place, but it's better than continuing the sort-merge join, as we can avoid sorting both join sides and read shuffle files locally to save network traffic (provided `spark.sql.adaptive.localShuffleReader.enabled` is true).

  <table class="spark-config">
     <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
     <tr>
       <td><code>spark.sql.adaptive.autoBroadcastJoinThreshold</code></td>
       <td>(none)</td>
       <td>
         Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when performing a join. By setting this value to -1, broadcasting can be disabled. The default value is the same as <code>spark.sql.autoBroadcastJoinThreshold</code>. Note that, this config is used only in adaptive framework.
       </td>
       <td>3.2.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.localShuffleReader.enabled</code></td>
       <td>true</td>
       <td>
         When true and <code>spark.sql.adaptive.enabled</code> is true, Spark tries to use local shuffle reader to read the shuffle data when the shuffle partitioning is not needed, for example, after converting sort-merge join to broadcast-hash join.
       </td>
       <td>3.0.0</td>
     </tr>
  </table>

### Converting sort-merge join to shuffled hash join
AQE converts sort-merge join to shuffled hash join when all post shuffle partitions are smaller than the threshold configured in `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`.

  <table class="spark-config">
     <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
     <tr>
       <td><code>spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold</code></td>
       <td>0</td>
       <td>
         Configures the maximum size in bytes per partition that can be allowed to build local hash map. If this value is not smaller than <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code> and all the partition sizes are not larger than this config, join selection prefers to use shuffled hash join instead of sort merge join regardless of the value of <code>spark.sql.join.preferSortMergeJoin</code>.
       </td>
       <td>3.2.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.enabled</code></td>
       <td>true</td>
       <td>
         When true, Spark converts a sort-merge join to a shuffled hash join during adaptive execution when the build side's materialized per-partition sizes are all within <code>spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold</code> (which additionally requires <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code> to not be larger than it). This is the master switch for the conversion. By default it only looks through the join's own required sort to reach a direct input shuffle; set <code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled</code> to true to also look through non-shuffle operators (such as aggregate, project, filter and window) sitting between the join and its input shuffle.
       </td>
       <td>4.3.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled</code></td>
       <td>false</td>
       <td>
         When true, the sort-merge join to shuffled hash join conversion additionally looks through non-shuffle operators (such as aggregate, project, filter and window) sitting between the join and its input shuffle, instead of only the join's own required sort. Has no effect unless <code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.enabled</code> is true.
       </td>
       <td>4.3.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.minWideningFactor</code></td>
       <td>1.0</td>
       <td>
         The lower bound applied to the row-widening factor used when the sort-merge-join to shuffled-hash-join conversion bounds a build side's shuffled hash map size. The factor scales the input shuffle bytes by the estimated per-row size growth of the operators between the join and its shuffle; a larger lower bound is more conservative and makes the conversion less likely when statistics may under-estimate the build size. Must be positive.
       </td>
       <td>4.3.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.costEvaluator.countLocalSort.enabled</code></td>
       <td>(value of <code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled</code>)</td>
       <td>
         When true, the default AQE cost evaluator also counts the number of local sorts as a lower-priority tiebreaker below the number of shuffles, so that among plans with the same number of shuffles the one with fewer local sorts is preferred. For example, a sort-merge join is replaced by a shuffled hash join only when the conversion does not push extra sorts elsewhere in the plan. Defaults to the value of <code>spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled</code>, so it is enabled together with the look-through conversion.
       </td>
       <td>4.3.0</td>
     </tr>
  </table>

### Optimizing Skew Join
Data skew can severely downgrade the performance of join queries. This feature dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed tasks into roughly evenly sized tasks. It takes effect when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.skewJoin.enabled` configurations are enabled.
  <table class="spark-config">
     <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
     <tr>
       <td><code>spark.sql.adaptive.skewJoin.enabled</code></td>
       <td>true</td>
       <td>
         When true and <code>spark.sql.adaptive.enabled</code> is true, Spark dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed partitions.
       </td>
       <td>3.0.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.skewJoin.skewedPartitionFactor</code></td>
       <td>5.0</td>
       <td>
         A partition is considered as skewed if its size is larger than this factor multiplying the median partition size and also larger than <code>spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes</code>.
       </td>
       <td>3.0.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes</code></td>
       <td>256MB</td>
       <td>
         A partition is considered as skewed if its size in bytes is larger than this threshold and also larger than <code>spark.sql.adaptive.skewJoin.skewedPartitionFactor</code> multiplying the median partition size. Ideally, this config should be set larger than <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code>.
       </td>
       <td>3.0.0</td>
     </tr>
     <tr>
       <td><code>spark.sql.adaptive.forceOptimizeSkewedJoin</code></td>
       <td>false</td>
       <td>
         When true, force enable OptimizeSkewedJoin, which is an adaptive rule to optimize skewed joins to avoid straggler tasks, even if it introduces extra shuffle.
       </td>
       <td>3.3.0</td>
     </tr>
   </table>

### Advanced Customization

You can control the details of how AQE works by providing your own cost evaluator class or by excluding AQE optimizer rules.

  <table class="spark-config">
    <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
    <tr>
      <td><code>spark.sql.adaptive.optimizer.excludedRules</code></td>
      <td>(none)</td>
      <td>
        Configures a list of rules to be disabled in the adaptive optimizer, in which the rules are specified by their rule names and separated by comma. The optimizer will log the rules that have indeed been excluded.
      </td>
      <td>3.1.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.adaptive.customCostEvaluatorClass</code></td>
      <td>(none)</td>
      <td>
        The custom cost evaluator class to be used for adaptive execution. If not being set, Spark will use its own <code>SimpleCostEvaluator</code> by default.
      </td>
      <td>3.2.0</td>
    </tr>
  </table>

## DataSource V2 Scan Partition Packing

A DataSource V2 batch scan runs one task per input partition the connector plans, and AQE cannot
resize a scan stage, since it works from shuffle statistics. With
`spark.sql.sources.v2.scanPartitionPacking.enabled`, Spark packs adjacent inputs of a scan into
fewer tasks, by the sizes they report, where a shuffle reads the scan through projections, filters,
sorts, partial aggregations or the streamed side of a broadcast hash join. It applies to keyed and
unkeyed scans, with or without V2 bucketing. Other scans are left unchanged, for example: a scan
that no shuffle reads, such as one that is collected, written, cached or checkpointed; a scan that a
storage-partitioned join or an aggregation on its keys uses; a scan that reaches the shuffle through
another operator, such as a union, a coalesce, the build side of a broadcast hash join, or an
expand; and scans of file-based V2 sources, which `spark.sql.files.*` already sizes. Spark packs at
the lowest point between the scan and the shuffle where no operator above relies on the scan's
partitioning or ordering, or has a non-deterministic expression. That is directly above the scan,
unless an operator on the path relies on the order or the partitioning the scan reports, such as a
sort aggregation with no sort of its own or a global sort that a keyed scan's layout satisfies, or
has a non-deterministic expression, such as `monotonically_increasing_id()` or a seeded `rand()`.
Spark then packs above the highest such operator.

When every input of a scan reports a non-negative `HasPartitionStatistics.sizeInBytes()`, Spark
packs consecutive inputs into tasks as it packs files: a file joins the current task unless its size
would take the task past the target, and an input joins only if all of the files it reports would.
Each input adds its size plus an opening cost for each file it reports through
`HasPartitionStatistics.filesCount()`, and at least one. Unlike files, which Spark sorts by size
before packing, the inputs keep the order the scan reads them in. The suggested minimum count helps
retain parallelism for small scans. Packing never divides a connector input, however large. Reported
sizes are estimates, so this is not a bound on runtime memory or CPU. As with
`spark.sql.files.maxPartitionNum`, when packing by size gives more tasks than
`spark.sql.sources.v2.scanPartitionPacking.maxPartitionNum`, Spark packs the inputs again with a
target of the scan's total size divided by that cap, ignoring
`spark.sql.sources.v2.scanPartitionPacking.maxPartitionBytes`. Unlike for files, it packs them again
only when that target is larger than the first one, since a target no larger could only give as many
tasks or more. If any input of a scan reports no valid size, Spark leaves the scan's inputs as they
are, unless `spark.sql.sources.v2.scanPartitionPacking.maxPartitionNum` is set. Then it groups all
of the scan's inputs by count into at most that many tasks, which balances input counts, not bytes.
This applies to any eligible V2 scan with such an input, such as a scan of a Python data source or
of a connector whose inputs do not implement `HasPartitionStatistics`, but not to file-based V2
sources. With `spark.python.worker.reuse` set to false, a task that packs the inputs of a Python
data source keeps a Python worker for each of them until it ends. Spark plans the packing for every
eligible scan before any input reports a size, so EXPLAIN shows its `PackScanPartitions` node, and a
local shuffle read over the shuffle reports no keyed layout, even when no input gets packed.

Spark decides the tasks when the shuffle's map stage runs, from the inputs that runtime filtering,
such as dynamic partition pruning, leaves. An input that runtime filtering emptied joins the task of
the input before it, or the first task when no input precedes it, even when Spark leaves the other
inputs as they are. EXPLAIN shows a `PackScanPartitions` node between the scan and the shuffle, and
its SQL metrics show the number of input partitions, the number of partitions it packed them into,
and the largest number of input partitions in one partition. The operators above the node run once
per packed task, so a partial aggregation there emits its rows per task. The operators below the
node, if any, run as they do without packing, once per input. Built-in expressions that take the
partition index, such as `spark_partition_id()`, `monotonically_increasing_id()` or a seeded
`rand()`, are non-deterministic, so they stay below the node and see the input's index, as in other
plans of the same scan. Code that reads `TaskContext.partitionId()`, such as a UDF, sees the packed
task's index wherever it runs, and so does the shuffle, so a round-robin repartition can place rows
differently. A task that packs several inputs prefers the host that more of them prefer than any
other host or, when no host is ahead, the hosts of the first of them that reports any, so inputs
that prefer other hosts can be read remotely. Packing can reduce useful parallelism, and fewer map
tasks limit how finely AQE can split a skewed shuffle partition, for skew joins and rebalances
alike. Under AQE, a local shuffle read with one mapper per task over a packed shuffle no longer
reports the scan's keyed layout, so where an operator needs that layout, AQE keeps the full shuffle
read. The default is off; connectors that already size their inputs need not enable it.

<table class="spark-config">
  <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
  <tr>
    <td><code>spark.sql.sources.v2.scanPartitionPacking.enabled</code></td>
    <td>false</td>
    <td>
      When true, pack the inputs of batch V2 scans that a shuffle reads into fewer tasks, by their
      reported sizes.
    </td>
    <td>4.5.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.sources.v2.scanPartitionPacking.maxPartitionBytes</code></td>
    <td>128MB</td>
    <td>
      The maximum number of bytes to pack into a single task, as
      <code>spark.sql.files.maxPartitionBytes</code> does for files. Spark never splits an input.
    </td>
    <td>4.5.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.sources.v2.scanPartitionPacking.minPartitionNum</code></td>
    <td>(none)</td>
    <td>
      Suggested minimum count of size-packed tasks. If not set, the default value is
      <code>spark.sql.leafNodeDefaultParallelism</code>. The count is not guaranteed.
    </td>
    <td>4.5.0</td>
  </tr>
  <tr>
    <td><code>spark.sql.sources.v2.scanPartitionPacking.maxPartitionNum</code></td>
    <td>(none)</td>
    <td>
      Suggested maximum count of packed tasks for a scan. As with
      <code>spark.sql.files.maxPartitionNum</code>, if packing by size gives more tasks, Spark packs
      the inputs again with a target of the scan's total size divided by this value, but unlike
      for files only when that target is larger than the first. A scan with an input that reports
      no valid size is grouped by count into at most this many tasks. Never applies to scans of
      file-based V2 sources.
    </td>
    <td>4.5.0</td>
  </tr>
</table>

## Storage Partition Join

Storage Partition Join (SPJ) is an optimization technique in Spark SQL that makes use of the existing storage layout to avoid the shuffle phase.

This is a generalization of the concept of Bucket Joins, which is only applicable for [bucketed](sql-data-sources-load-save-functions.html#bucketing-sorting-and-partitioning) tables, to tables partitioned by functions registered in FunctionCatalog. Storage Partition Joins are currently supported for compatible V2 DataSources.

The following SQL properties enable Storage Partition Join in different join queries with various optimizations.

  <table class="spark-config">
    <thead><tr><th>Property Name</th><th>Default</th><th>Meaning</th><th>Since Version</th></tr></thead>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.enabled</code></td>
      <td>true</td>
      <td>
        When true, try to eliminate shuffle by using the partitioning reported by a compatible V2 data source.
      </td>
      <td>3.3.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.pushPartValues.enabled</code></td>
      <td>true</td>
      <td>
        When enabled, try to eliminate shuffle if one side of the join has missing partition values from the other side. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true.
      </td>
      <td>3.4.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.requireAllClusterKeysForCoPartition</code></td>
      <td>true</td>
      <td>
        When true, storage-partitioned join requires every join or MERGE key to be covered by some partition key (rather than matching the partition keys positionally) to eliminate shuffle. The same applies when <code>spark.sql.sources.v2.bucketing.shuffle.enabled</code> shuffles only one side onto the partition keys of the other. When the partition keys cover only part of the join or MERGE keys, set to <b>false</b> to eliminate shuffle, at the risk of data skew and reduced parallelism from the coarser storage partitioning. Storage-partitioned layouts read <code>spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled</code>, which defaults to this config. To keep the requirement for hash partitionings, set that one to <b>false</b> instead.
      </td>
      <td>3.3.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled</code></td>
      <td>(value of <code>spark.sql.requireAllClusterKeysForCoPartition</code>)</td>
      <td>
        When true, a storage-partitioned join, or the one-side shuffle of <code>spark.sql.sources.v2.bucketing.shuffle.enabled</code>, runs on the partition keys only if they cover every join, cogroup or MERGE key. Set to <b>false</b> to also allow partition keys that cover only some of those keys, at the risk of data skew and reduced parallelism from the coarser storage partitioning. Hash partitionings still follow <code>spark.sql.requireAllClusterKeysForCoPartition</code>.
      </td>
      <td>4.4.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled</code></td>
      <td>false</td>
      <td>
        When true, and when the join is not a full outer join, enable skew optimizations to handle partitions with large amounts of data when avoiding shuffle. One side will be chosen as the big table based on table statistics, and the splits on this side will be partially-clustered. The splits of the other side will be grouped and replicated to match. This config requires both <code>spark.sql.sources.v2.bucketing.enabled</code> and <code>spark.sql.sources.v2.bucketing.pushPartValues.enabled</code> to be true.
      </td>
      <td>3.4.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.skewJoin.enabled</code></td>
      <td>false</td>
      <td>
        During a storage-partitioned join, whether to split skewed key groups instead of coalescing each key's input partitions into a single partition. A key group is skewed when its input partition count on either join side is larger than the maximum of <code>spark.sql.sources.v2.bucketing.skewJoin.skewedPartitionsPerGroupThreshold</code> and that side's median group count times <code>spark.sql.sources.v2.bucketing.skewJoin.skewedGroupFactor</code>. An eligible skewed side spreads its input partitions over output partitions holding about <code>spark.sql.sources.v2.bucketing.advisoryInputPartitionsPerOutputPartition</code> of them each, and the other side replicates its group to each of those; if the join type forbids replicating that side the roles swap where they can. The counts are the only evidence, so a key spread over many small input partitions is split like a large one, and a key held in one huge input partition is not split at all; the other side's group is read once per output partition. The distributing side's own count must also exceed the threshold and its spread land on more than one partition, else the key stays coalesced. When <code>spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled</code> is also enabled, a skewed key takes the per-key split and the remaining keys keep the partially clustered layout. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true. Already compatible key layouts do not require partition-value pushdown or subset-key permission.
      </td>
      <td>4.5.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.skewJoin.skewedPartitionsPerGroupThreshold</code></td>
      <td>5</td>
      <td>
        A key group of a storage-partitioned join is considered skewed when its input partition count on that side is larger than the maximum of this threshold and that side's median group count times <code>spark.sql.sources.v2.bucketing.skewJoin.skewedGroupFactor</code>. The partition-count counterpart of <code>spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes</code>, with a different consequence: a key held in one huge input partition is not skewed here, while a key spread over many small ones can be. Takes effect only when <code>spark.sql.sources.v2.bucketing.skewJoin.enabled</code> is true.
      </td>
      <td>4.5.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.skewJoin.skewedGroupFactor</code></td>
      <td>5.0</td>
      <td>
        A key group of a storage-partitioned join is considered skewed when its input partition count on that side is larger than the maximum of <code>spark.sql.sources.v2.bucketing.skewJoin.skewedPartitionsPerGroupThreshold</code> and that side's median group count times this factor. The partition-count counterpart of <code>spark.sql.adaptive.skewJoin.skewedPartitionFactor</code>. Takes effect only when <code>spark.sql.sources.v2.bucketing.skewJoin.enabled</code> is true.
      </td>
      <td>4.5.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.advisoryInputPartitionsPerOutputPartition</code></td>
      <td>1</td>
      <td>
        When a skewed key group of a storage-partitioned join is split, the number of input partitions each output partition holds: the distributing side's n splits are spread over ceil(n / advisory) output partitions in contiguous chunks, and the other side's group is replicated that many times. The partition-count counterpart of <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code>. The default of 1 spreads one input partition per output partition; raise it to trade split parallelism for fewer replicated reads. Takes effect only when <code>spark.sql.sources.v2.bucketing.skewJoin.enabled</code> is true.
      </td>
      <td>4.5.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys.enabled</code></td>
      <td>false</td>
      <td>
        When enabled, try to avoid shuffle if join or MERGE condition does not include all partition columns. The two sides can also be paired on the partition keys they share, with one side's keys reordered or positions the other side does not have dropped, even where the condition includes every partition column; the join then runs on the partitions of the kept layout, which can be fewer than a shuffle would give. A position that is the only coverage of a join key is dropped only when <code>spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled</code> is false. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true.
      </td>
      <td>4.0.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled</code></td>
      <td>false</td>
      <td>
        When enabled, try to avoid shuffle if partition transforms are compatible but not identical. This config requires both <code>spark.sql.sources.v2.bucketing.enabled</code> and <code>spark.sql.sources.v2.bucketing.pushPartValues.enabled</code> to be true, and <code>spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled</code> to be false.
      </td>
      <td>4.0.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.shuffle.enabled</code></td>
      <td>false</td>
      <td>
        When enabled, try to avoid shuffle on one side of the join, by recognizing the partitioning reported by a V2 data source on the other side.
      </td>
      <td>4.0.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.partition.filter.enabled</code></td>
      <td>true</td>
      <td>
        When enabled, key groups that cannot produce output for the join type may be skipped, instead of being filled with empty partitions on the side that does not hold them. For example, an inner join may scan only the key groups present on both sides. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true, together with either <code>spark.sql.sources.v2.bucketing.pushPartValues.enabled</code> or <code>spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys.enabled</code>.
      </td>
      <td>4.0.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.sorting.enabled</code></td>
      <td>false</td>
      <td>
        When enabled, Spark satisfies a sort on the partition key expressions from the partitioning reported by a V2 data source, so no shuffle is added for that sort. The parallelism of the sorted output is then whatever the data source's partition layout provides, and there is no shuffle stage left for adaptive partition coalescing or skew splitting to balance. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true.
      </td>
      <td>4.0.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.partitionKeyOrdering.enabled</code></td>
      <td>true</td>
      <td>
        When enabled, Spark derives the output ordering of a V2 scan from its partition key expressions, if the source reports a keyed partitioning and no ordering that Spark keeps for the scan output. For example, the source reports none, an empty one, or one that starts with a sort order on a column pruned from the scan output or on a partition transform and has no later sort order on a partition key other than a transform. All rows of such a partition share one key value, so the partition is trivially sorted by those expressions, and a sort Spark would otherwise add becomes unnecessary. Partition transforms such as <code>days(ts)</code> or <code>bucket(8, id)</code> are left out of the ordering. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true.
      </td>
      <td>4.2.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.preserveKeyOrderingOnCoalesce.enabled</code></td>
      <td>true</td>
      <td>
        When enabled, <code>GroupPartitionsExec</code> reports sort orders over partition key expressions after coalescing several input partitions into one. The merged partitions share the same partition key value, so these orders still hold, while orders over other columns are lost by the concatenation. Sort orders over partition transforms such as <code>days(ts)</code> or <code>bucket(8, id)</code> are left out. No order is reported when the join reduced the partition keys onto a common key space (see <code>spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled</code>), because the merged partitions then share only the reduced key. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true.
      </td>
      <td>4.2.0</td>
    </tr>
    <tr>
      <td><code>spark.sql.sources.v2.bucketing.preserveOrderingOnCoalesce.enabled</code></td>
      <td>false</td>
      <td>
        When enabled, <code>GroupPartitionsExec</code> may preserve the child's full ordering through a sorted merge instead of concatenation, rather than only the orderings over partition key expressions that <code>spark.sql.sources.v2.bucketing.preserveKeyOrderingOnCoalesce.enabled</code> preserves. The sorted merge is selected only where a downstream ordering is otherwise unsatisfied and the merge is feasible, that is, the node coalesces partitions sharing a key, the child reports a non-empty ordering, and every operator below it is one Spark can drive from several partitions at once; otherwise the node concatenates. Where it applies, it removes a downstream sort when data is both partitioned and sorted, but a sorted merge costs more than concatenation, especially when merging many partitions, and it gives up columnar execution for the merged plan. This config requires <code>spark.sql.sources.v2.bucketing.enabled</code> to be true.
      </td>
      <td>4.2.0</td>
    </tr>
  </table>

If Storage Partition Join is performed, the query plan will not contain Exchange nodes prior to the join.

The following example uses Iceberg ([https://iceberg.apache.org/docs/latest/spark-getting-started/](https://iceberg.apache.org/docs/latest/spark-getting-started/)), a Spark V2 DataSource that supports Storage Partition Join.
```sql
CREATE TABLE prod.db.target (id INT, salary INT, dep STRING)
USING iceberg
PARTITIONED BY (dep, bucket(8, id))

CREATE TABLE prod.db.source (id INT, salary INT, dep STRING)
USING iceberg
PARTITIONED BY (dep, bucket(8, id))

EXPLAIN SELECT * FROM target t INNER JOIN source s
ON t.dep = s.dep AND t.id = s.id

-- Plan without Storage Partition Join
== Physical Plan ==
* Project (12)
+- * SortMergeJoin Inner (11)
   :- * Sort (5)
   :  +- Exchange (4) // DATA SHUFFLE
   :     +- * Filter (3)
   :        +- * ColumnarToRow (2)
   :           +- BatchScan (1)
   +- * Sort (10)
      +- Exchange (9) // DATA SHUFFLE
         +- * Filter (8)
            +- * ColumnarToRow (7)
               +- BatchScan (6)


SET 'spark.sql.sources.v2.bucketing.enabled' 'true'
SET 'spark.sql.iceberg.planning.preserve-data-grouping' 'true'
SET 'spark.sql.sources.v2.bucketing.pushPartValues.enabled' 'true'

-- Plan with Storage Partition Join
== Physical Plan ==
* Project (10)
+- * SortMergeJoin Inner (9)
   :- * Sort (4)
   :  +- * Filter (3)
   :     +- * ColumnarToRow (2)
   :        +- BatchScan (1)
   +- * Sort (8)
      +- * Filter (7)
         +- * ColumnarToRow (6)
            +- BatchScan (5)
```

For skewed joins, consider enabling
`spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled` and measuring its
effect on your workload. This option replicates partitions from one side of the join and may
increase the amount of data read; the example above leaves it at its default of `false`.
