---
layout: global
title: BIN BY Clause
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

The `BIN BY` clause aligns the rows of a relation to a grid of time bins.
Each input row has a time range, which a start column and an end column define. `BIN BY`
returns one row for each bin that the time range overlaps. In each returned row, `BIN BY`
scales the columns listed in `DISTRIBUTE UNIFORM` by the fraction of the time range that is in the bin.

The result has the columns of the relation, followed by three columns:

* `bin_start`: the inclusive start of the bin, with the type of `range_start`.
* `bin_end`: the exclusive end of the bin, with the type of `range_start`.
* `bin_distribute_ratio`: a `DOUBLE`, the fraction of the time range that is in the bin.

Use `BIN BY` to put measurements with different time ranges on a common grid. Then
aggregate the result.

`BIN BY` is disabled by default. Set `spark.sql.binByRelationOperator.enabled` to `true`
to enable the syntax. When disabled, `BIN BY` fails with `UNSUPPORTED_FEATURE.BIN_BY`.

### Syntax

```sql
relation BIN BY (
    RANGE range_start TO range_end
    BIN WIDTH bin_width
    [ ALIGN TO origin ]
    DISTRIBUTE UNIFORM ( distribute_column [, ...] )
    [ BIN_START AS bin_start_alias ]
    [ BIN_END AS bin_end_alias ]
    [ BIN_DISTRIBUTE_RATIO AS bin_distribute_ratio_alias ] )
    [ [ AS ] table_alias ]
```

### Parameters

* **relation**

    The relation whose rows `BIN BY` aligns.

* **range_start**, **range_end**

    The names of the columns of `relation` that hold the start and the end of the time
    range. The start is inclusive and the end is exclusive. The two columns must have the
    same type, which is `TIMESTAMP` or `TIMESTAMP_NTZ`.

* **bin_width**

    A constant expression that specifies the width of each bin, for example
    `INTERVAL '5' MINUTE`. The expression must be a day-time `INTERVAL` that is greater
    than zero.

    For `TIMESTAMP_NTZ`, every bin is exactly `bin_width` long. For `TIMESTAMP`, the session time
    zone also shapes the grid:

    * When `bin_width` is at least one day, the whole days between `origin` and a bin boundary
      are calendar days in the session time zone. A bin near a daylight saving time change can
      then be shorter or longer than `bin_width`. For example, a 1-day bin that spans the change
      is 23 or 25 hours long.
    * When `bin_width` is shorter than one day, every bin is exactly `bin_width` long. The bins
      can start at different local times in summer and in winter. For example, with the default
      `origin` in `America/Los_Angeles`, 6-hour bins start at 00:00 in winter and at 01:00 in
      summer.

* **origin**

    A constant expression that sets the alignment of the bin grid. One bin starts at
    `origin`, and the grid extends from there in both directions. The expression must have
    the same type as `range_start`. The default is `1970-01-01 00:00:00`. For `TIMESTAMP`,
    the default is in the session time zone.

* **distribute_column**

    The name of a column of `relation` whose values `BIN BY` scales. The column must be a
    `FLOAT` or a `DOUBLE`. To distribute a column of a different numeric type, cast the
    column to `DOUBLE` in a subquery.

* **bin_start_alias**, **bin_end_alias**, **bin_distribute_ratio_alias**

    Optional names for the three columns that `BIN BY` adds to the result.

* **table_alias**

    An optional name for the result.

`range_start`, `range_end`, and each `distribute_column` must be a top-level column of
`relation`. A nested field or an expression is not supported.

### Notes

* In each returned row, each `distribute_column` holds the input value multiplied by
  `bin_distribute_ratio`. The other columns hold the input values.
* In the result, each `distribute_column` and the three added columns do not have the qualifier
  of `relation`, so use `requests` instead of `metrics.requests`. To qualify these columns,
  specify a `table_alias`.
* `DISTRIBUTE UNIFORM` assumes that each value is spread evenly over its time range. The
  result is an estimate. If the time range is much longer than `bin_width`, the estimate is less
  accurate, because real values change during the range. An example is a 24-hour range that you
  split into 1-minute bins.
* Each `distribute_column` must hold the change during the time range, not a running total.
* `BIN BY` does not aggregate rows. To get one row for each bin, group the result by
  `bin_start`.
* `BIN BY` returns no row for a bin that no time range overlaps.
* If `range_start` is equal to `range_end`, `BIN BY` returns one row, and
  `bin_distribute_ratio` is `1.0`.
* If `range_start` or `range_end` is `NULL`, `BIN BY` returns one row. In this row, the
  three added columns and each `distribute_column` are `NULL`.
* If `range_start` is greater than `range_end`, the query fails with
  `BIN_BY_INVALID_RANGE`.

### Examples

```sql
SET spark.sql.binByRelationOperator.enabled=true;

CREATE OR REPLACE TEMP VIEW metrics(time_start, time_end, host, requests) AS
  VALUES (TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-01 00:05:00', 'web-1', 100.0D),
         (TIMESTAMP '2025-01-01 00:02:00', TIMESTAMP '2025-01-01 00:12:00', 'web-2', 300.0D);

-- Align the rows to 5-minute bins.
-- The time range of web-1 is in one bin. The time range of web-2 overlaps three bins.
SELECT * FROM metrics
  BIN BY (RANGE time_start TO time_end
          BIN WIDTH INTERVAL '5' MINUTE
          DISTRIBUTE UNIFORM (requests))
  ORDER BY host, bin_start;
+-------------------+-------------------+-----+--------+-------------------+-------------------+--------------------+
|         time_start|           time_end| host|requests|          bin_start|            bin_end|bin_distribute_ratio|
+-------------------+-------------------+-----+--------+-------------------+-------------------+--------------------+
|2025-01-01 00:00:00|2025-01-01 00:05:00|web-1|   100.0|2025-01-01 00:00:00|2025-01-01 00:05:00|                 1.0|
|2025-01-01 00:02:00|2025-01-01 00:12:00|web-2|    90.0|2025-01-01 00:00:00|2025-01-01 00:05:00|                 0.3|
|2025-01-01 00:02:00|2025-01-01 00:12:00|web-2|   150.0|2025-01-01 00:05:00|2025-01-01 00:10:00|                 0.5|
|2025-01-01 00:02:00|2025-01-01 00:12:00|web-2|    60.0|2025-01-01 00:10:00|2025-01-01 00:15:00|                 0.2|
+-------------------+-------------------+-----+--------+-------------------+-------------------+--------------------+

-- Compute the total number of requests for each bin.
SELECT bin_start, sum(requests) AS requests FROM metrics
  BIN BY (RANGE time_start TO time_end
          BIN WIDTH INTERVAL '5' MINUTE
          DISTRIBUTE UNIFORM (requests))
  GROUP BY bin_start
  ORDER BY bin_start;
+-------------------+--------+
|          bin_start|requests|
+-------------------+--------+
|2025-01-01 00:00:00|   190.0|
|2025-01-01 00:05:00|   150.0|
|2025-01-01 00:10:00|    60.0|
+-------------------+--------+

-- Start the 10-minute bins at 5 minutes after the hour, and rename the added columns.
SELECT host, requests, window_start, window_end, fraction FROM metrics
  BIN BY (RANGE time_start TO time_end
          BIN WIDTH INTERVAL '10' MINUTE
          ALIGN TO TIMESTAMP '2025-01-01 00:05:00'
          DISTRIBUTE UNIFORM (requests)
          BIN_START AS window_start
          BIN_END AS window_end
          BIN_DISTRIBUTE_RATIO AS fraction)
  ORDER BY host, window_start;
+-----+--------+-------------------+-------------------+--------+
| host|requests|       window_start|         window_end|fraction|
+-----+--------+-------------------+-------------------+--------+
|web-1|   100.0|2024-12-31 23:55:00|2025-01-01 00:05:00|     1.0|
|web-2|    90.0|2024-12-31 23:55:00|2025-01-01 00:05:00|     0.3|
|web-2|   210.0|2025-01-01 00:05:00|2025-01-01 00:15:00|     0.7|
+-----+--------+-------------------+-------------------+--------+
```

### Related Statements

* [SELECT](sql-ref-syntax-qry-select.html)
* [GROUP BY Clause](sql-ref-syntax-qry-select-groupby.html)
