---
layout: global
title: COLUMNS Expression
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

A `COLUMNS` expression applies one expression to many columns. A select item, or a top-level `AND`
conjunct of the `WHERE` condition, that contains `COLUMNS` is repeated once for each matching column
of the `FROM` clause, in column order, with `COLUMNS` replaced by that column.

* In the select list, each copy is its own result column. A select item that is only `COLUMNS`
  keeps the column names, like a [star](sql-ref-syntax-qry-star.html). Other copies get the usual
  generated names, such as `max(price_a)`. The select item cannot have an alias.
* In the `WHERE` clause, the copies of each conjunct are combined with `AND`: the conjunct must hold
  for every matching column. A conjunct without `COLUMNS` is kept once.

All `COLUMNS` in one select item, or in one `WHERE` conjunct, must match the same columns, and they
expand together; different conjuncts may match different columns.
`COLUMNS` is not allowed in other clauses, such as `GROUP BY` or `ORDER BY`.
A select list that contains `COLUMNS` cannot be grouped by ordinal positions, such as `GROUP BY 1`,
including inside `ROLLUP`, `CUBE` and `GROUPING SETS`; name the grouping columns instead. In a pipe
`|> AGGREGATE`, `GROUP BY` ordinals refer to input columns and can be used with `COLUMNS`.

### Syntax

```
COLUMNS ( { star | regex | lambda_function } )
```

### Parameters

* **star**

  A [star](sql-ref-syntax-qry-star.html), such as `*`, `t.*`, `s.*` for the fields of a struct `s`,
  or `* EXCEPT (column_name [, ...])`. `COLUMNS` matches the columns that the star names.

* **regex**

  A constant `STRING` regular expression. `COLUMNS` matches the columns whose whole name matches it,
  case insensitively unless `spark.sql.caseSensitive` is `true`.

* **lambda_function**

  A lambda function with one parameter,
  `name -> condition`. The parameter is the column name, as a `STRING`. `COLUMNS` matches the
  columns for which the deterministic `BOOLEAN` condition is true. The condition can reference only
  the parameter, and cannot use an expression that Spark cannot evaluate while analyzing the query,
  such as a Python UDF or `current_user()`.

`COLUMNS` must match at least one column. To call a function named `columns`, quote or qualify its
name, for example `` `columns`(x) ``.

### Examples

```sql
CREATE TEMPORARY VIEW sensors AS SELECT * FROM VALUES
  (1, 10.0D, 20.0D, CAST(NULL AS DOUBLE)),
  (2, 15.0D, 25.0D, 30.0D)
  AS sensors(id, temp_a, temp_b, temp_c);

-- Select the columns whose names match a regular expression.
SELECT COLUMNS('temp_.*') FROM sensors;
+------+------+------+
|temp_a|temp_b|temp_c|
+------+------+------+
|  10.0|  20.0|  NULL|
|  15.0|  25.0|  30.0|
+------+------+------+

-- Apply an aggregate function to each matching column.
SELECT max(COLUMNS('temp_.*')) FROM sensors;
+-----------+-----------+-----------+
|max(temp_a)|max(temp_b)|max(temp_c)|
+-----------+-----------+-----------+
|       15.0|       25.0|       30.0|
+-----------+-----------+-----------+

-- Count the NULL values in each column except id.
SELECT count_if(COLUMNS(* EXCEPT (id)) IS NULL) FROM sensors;
+--------------------------+--------------------------+--------------------------+
|count_if((temp_a IS NULL))|count_if((temp_b IS NULL))|count_if((temp_c IS NULL))|
+--------------------------+--------------------------+--------------------------+
|                         0|                         0|                         1|
+--------------------------+--------------------------+--------------------------+

-- Select columns with a lambda function on the column name.
SELECT COLUMNS(c -> c = 'id' OR endswith(c, '_b')) FROM sensors;
+--+------+
|id|temp_b|
+--+------+
| 1|  20.0|
| 2|  25.0|
+--+------+

-- Keep the rows where every temp_ column is not NULL.
SELECT id FROM sensors WHERE COLUMNS('temp_.*') IS NOT NULL;
+--+
|id|
+--+
| 2|
+--+
```

### Related

* [SELECT Main](sql-ref-syntax-qry-select.html)
* [star (*) Clause](sql-ref-syntax-qry-star.html)
* [WHERE Clause](sql-ref-syntax-qry-select-where.html)
