---
layout: global
title: Common Table Expression (CTE)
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

A common table expression (CTE) defines a temporary result set that a user can reference possibly multiple times within the scope of a SQL statement. A CTE is used mainly in a SELECT statement.

### Syntax

```sql
WITH common_table_expression [ , ... ]
```

While `common_table_expression` is defined as
```sql
expression_name [ ( column_name [ , ... ] ) ] [ AS ] [ [ NOT ] MATERIALIZED ] ( query )
```

### Parameters

* **expression_name**

    Specifies a name for the common table expression.

* **MATERIALIZED**, **NOT MATERIALIZED**

    Optionally specifies how the common table expression is evaluated. `MATERIALIZED` forces it
    to be evaluated once and shared by all references. `NOT MATERIALIZED` forces it to be inlined,
    so that each reference is planned and evaluated independently, and non-deterministic
    expressions such as `rand()` may yield different values per reference. A `MATERIALIZED`
    common table expression cannot reference columns of an outer query. `MATERIALIZED` is not
    supported in a statement whose common table expressions are always inlined, such as a
    multi-insert statement, in a subquery whose WITH clause or query references columns of an
    outer query, nor for a common table expression of an enclosing query that the scalar subquery
    of the `TIMESTAMP AS OF` clause of a time travel reads, directly or through another common
    table expression, whether or not the rest of the query reads it too. The same holds for a
    `MATERIALIZED` common table expression that is defined inside a common table expression of
    an enclosing query that the subquery reads. `NOT MATERIALIZED` is supported in all of them.
    Omit both to let Spark decide whether to inline the common table expression into its
    references or to evaluate it once and share the result. The scalar subquery of the
    `TIMESTAMP AS OF` clause of a time travel is evaluated on its own each time the statement is
    analyzed, so a common table expression of an enclosing query that it reads is evaluated for
    it apart from the other references. A `MATERIALIZED` common table expression that is defined
    in the WITH clause of that subquery itself is evaluated once for each evaluation of the
    subquery. A multi-insert statement evaluates the subquery of a time travel in its FROM
    clause once for each of its INSERT clauses.

* **query**

    A [SELECT statement](sql-ref-syntax-qry-select.html).

### Examples

```sql
-- CTE with multiple column aliases
WITH t(x, y) AS (SELECT 1, 2)
SELECT * FROM t WHERE x = 1 AND y = 2;
+---+---+
|  x|  y|
+---+---+
|  1|  2|
+---+---+

-- CTE in CTE definition
WITH t AS (
    WITH t2 AS (SELECT 1)
    SELECT * FROM t2
)
SELECT * FROM t;
+---+
|  1|
+---+
|  1|
+---+

-- CTE evaluated once and shared by all references
WITH t AS MATERIALIZED (SELECT 1 AS x)
SELECT * FROM t JOIN t AS t2 ON t.x = t2.x;
+---+---+
|  x|  x|
+---+---+
|  1|  1|
+---+---+

-- CTE in subquery
SELECT max(c) FROM (
    WITH t(c) AS (SELECT 1)
    SELECT * FROM t
);
+------+
|max(c)|
+------+
|     1|
+------+

-- CTE in subquery expression
SELECT (
    WITH t AS (SELECT 1)
    SELECT * FROM t
);
+----------------+
|scalarsubquery()|
+----------------+
|               1|
+----------------+

-- CTE in CREATE VIEW statement
CREATE VIEW v AS
    WITH t(a, b, c, d) AS (SELECT 1, 2, 3, 4)
    SELECT * FROM t;
SELECT * FROM v;
+---+---+---+---+
|  a|  b|  c|  d|
+---+---+---+---+
|  1|  2|  3|  4|
+---+---+---+---+

WITH
    t AS (SELECT 1),
    t2 AS (
        WITH t AS (SELECT 2)
        SELECT * FROM t
    )
SELECT * FROM t2;
+---+
|  2|
+---+
|  2|
+---+
```

### Related Statements

* [SELECT](sql-ref-syntax-qry-select.html)
