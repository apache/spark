---
layout: global
title: Sampling Queries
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

### Description

The `TABLESAMPLE` statement returns a sampled subset of a table. Spark supports the following
sampling methods:

* `BERNOULLI`: Row-level sampling. Each row is independently selected with the given probability.
  `BERNOULLI` is the default for `PERCENT` and `BUCKET`.
* `SYSTEM`: Block-level sampling. Whole blocks of data, such as file splits or partitions, are
  sampled. The exact number of rows returned depends on the block layout of the data source.

The following sampling clauses are supported:

* `TABLESAMPLE (x ROWS)`: Returns at most `x` rows. It is equivalent to `LIMIT x` and does not
  perform random sampling.
* `TABLESAMPLE [BERNOULLI] (x PERCENT)`: Samples approximately `x` percent of the rows.
  Percentages are between 0 and 100.
* `TABLESAMPLE [BERNOULLI] (BUCKET x OUT OF y)`: Samples an `x` out of `y` fraction of the rows.
* `TABLESAMPLE SYSTEM (x PERCENT)`: Samples approximately `x` percent of the data in whole blocks.

`REPEATABLE (seed)` seeds the random selection for `BERNOULLI` sampling with `PERCENT` or
`BUCKET`. It is not supported with `SYSTEM`. `ROWS` is equivalent to `LIMIT` and does not use the
seed.

`SYSTEM` sampling requires a direct scan of a DataSource V2 table whose data source implements
[`SupportsPushDownTableSample`](api/java/org/apache/spark/sql/connector/read/SupportsPushDownTableSample.html)
and supports block-level sampling. Only column selection may appear between `TABLESAMPLE SYSTEM`
and the table scan. A data source that supports only row-level sampling is not sufficient. If the
data source does not support block-level sampling, or if the sample is applied above a filter,
join, aggregation, or another operation, the query fails with an analysis error.

**Note:** `TABLESAMPLE` with `PERCENT` or `BUCKET` returns an approximate number of rows or
fraction; it is not guaranteed to return exactly the requested result.

### Syntax

```sql
TABLESAMPLE [ BERNOULLI ] (
    { integer_expression | decimal_expression } PERCENT
    | integer_expression ROWS
    | BUCKET integer_expression OUT OF integer_expression
) [ REPEATABLE ( seed ) ]

TABLESAMPLE SYSTEM ( { integer_expression | decimal_expression } PERCENT )
```

### Examples

```sql
SELECT * FROM test;
+--+----+
|id|name|
+--+----+
| 5|Alex|
| 8|Lucy|
| 2|Mary|
| 4|Fred|
| 1|Lisa|
| 9|Eric|
|10|Adam|
| 6|Mark|
| 7|Lily|
| 3|Evan|
+--+----+

SELECT * FROM test TABLESAMPLE (50 PERCENT);
+--+----+
|id|name|
+--+----+
| 5|Alex|
| 2|Mary|
| 4|Fred|
| 9|Eric|
|10|Adam|
| 3|Evan|
+--+----+

-- BERNOULLI can be specified explicitly. With REPEATABLE, the same seed returns the same sample
-- when the input data, its partitioning, the row order, and the physical plan are unchanged.
SELECT * FROM test TABLESAMPLE BERNOULLI (50 PERCENT) REPEATABLE (42);

SELECT * FROM test TABLESAMPLE (5 ROWS);
+--+----+
|id|name|
+--+----+
| 5|Alex|
| 8|Lucy|
| 2|Mary|
| 4|Fred|
| 1|Lisa|
+--+----+

SELECT * FROM test TABLESAMPLE (BUCKET 4 OUT OF 10);
+--+----+
|id|name|
+--+----+
| 8|Lucy|
| 2|Mary|
| 9|Eric|
| 6|Mark|
+--+----+

-- BUCKET sampling also accepts REPEATABLE.
SELECT * FROM test TABLESAMPLE (BUCKET 4 OUT OF 10) REPEATABLE (42);

-- SYSTEM sampling requires a DataSource V2 table whose data source supports block-level
-- sampling. The data source determines which blocks are sampled.
SELECT * FROM catalog.db.events TABLESAMPLE SYSTEM (50 PERCENT);
```

### DataFrame API

[SPARK-56503](https://issues.apache.org/jira/browse/SPARK-56503) tracks adding the DataFrame API
equivalent, `Dataset.sample(fraction, sampleMethod)`. The existing `Dataset.sample(fraction)`
overload uses `BERNOULLI`; the new `sampleMethod` argument selects `bernoulli` or `system`
(case-insensitive). As in SQL, `system` requires a DataSource V2 table that supports block-level
sampling and does not accept a seed. This overload is not yet available in Spark.

### Related Statements

* [SELECT](sql-ref-syntax-qry-select.html)
