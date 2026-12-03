---
layout: global
title: CREATE METRIC VIEW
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

A metric view is a persistent view. Its definition is a YAML document, not a query. The
document names these items:

- A source: a table, a view that is not a metric view, or a SQL query.
- An optional filter.
- A list of **dimensions**. A dimension is an expression that a query can group and filter by.
- A list of **measures**. A measure is an aggregate expression.

A query reads a measure with the `MEASURE()` aggregate function. Spark calculates the expression
of the measure over the source, at the grain of the `GROUP BY` of that query. Thus one definition
gives each level of aggregation. `CREATE VIEW ... WITH METRICS` creates a metric view. The view
stores only metadata, and `ALTER VIEW` and `DROP VIEW` change only metadata.

Metric views are always persistent. There is no `TEMPORARY` form.

The [Metric Views Programming Guide](metric-views-programming-guide.html) describes how to query
a metric view, how Spark calculates `MEASURE()`, and how to model dimensions and measures.

### Syntax

```sql
CREATE [ OR REPLACE ] VIEW [ IF NOT EXISTS ] view_identifier
    [ ( column_name [ COMMENT column_comment ], ... ) ]
    create_metric_view_clauses AS $[tag]$ yaml_definition $[tag]$
```

### Parameters

* **OR REPLACE**

    If a view with the same name exists, the statement replaces it. To replace an existing view,
    the catalog must implement `ViewCatalog`. In the session catalog (`spark_catalog`), drop the
    view and create it again. You cannot use `OR REPLACE` together with `IF NOT EXISTS`. A Data
    Source V2 catalog that does not implement `ViewCatalog` rejects `CREATE VIEW ... WITH METRICS`
    with `MISSING_CATALOG_ABILITY.VIEWS`.

* **IF NOT EXISTS**

    Creates the view only if no table or view with that name exists. If one exists, the
    statement is successful and keeps the existing definition.

* **view_identifier**

    Specifies a view name. The name can include a namespace, or a catalog and a namespace. If the
    name does not include a namespace, Spark creates the view in the current schema.

    **Syntax:** `[ catalog_name. ] [ database_name. ] view_name`

* **( column_name [ COMMENT column_comment ], ... )**

    Optional names and comments for the columns of the view, in the order of the definition: all
    dimensions first, then all measures. The list must name the same number of columns as the
    definition. A query refers to a dimension or a measure by the name in this list, not by its
    name in the YAML document.

* **create_metric_view_clauses**

    You can write these clauses in any order. Each clause can occur one time only. The statement must
    have `WITH METRICS` and `LANGUAGE YAML`.

    * `WITH METRICS` identifies the view as a metric view.
    * `LANGUAGE YAML` gives the language of the body. `YAML` is the only language that Spark
      accepts.
    * `[ COMMENT view_comment ]` gives a description of the view.
    * `[ TBLPROPERTIES ( property_name = property_value [ , ... ] ) ]` adds metadata as key-value
      pairs. Spark also adds these properties:
      * `metric_view.from.type`: `ASSET` for a table or view name, `SQL` for a query.
      * `metric_view.from.name` or `metric_view.from.sql`.
      * `metric_view.where`, if the definition has a filter.

      These properties give information only. Spark truncates the SQL and filter values to 1024
      characters. If you set a value for one of these keys, Spark overwrites the value.

* **yaml_definition**

    The definition, as a dollar-quoted string (`$$ ... $$`, or `$tag$ ... $tag$` with any tag).
    The document can have only these keys. Any other key, at the top level or on a column, causes
    the error `INVALID_METRIC_VIEW_YAML`.

    * **version**

      Required. The version of the definition format. `0.1` is the only version that Spark
      accepts.

    * **source**

      Required. The name of a table or of a view that is not a metric view, or a SQL query. The
      name can include a catalog and a namespace. Spark first tries to read the value as a
      multi-part identifier. If the value is not an identifier, Spark parses it as a query.

      To use a metric view as the base, use a query source that reads it with `MEASURE()`. A
      persistent metric view cannot refer to temporary views or session variables
      (`INVALID_TEMP_OBJ_REFERENCE`).

    * **filter**

      Optional. A boolean expression over the columns of the source. Spark applies the filter
      before the `WHERE` clause of each query. The filter can refer to source columns that are not
      dimensions.

    * **dimensions**

      Optional. A list of `{ name, expr }` entries. `expr` is a SQL expression over the columns of
      the source that is not an aggregate.

    * **measures**

      Optional. A list of `{ name, expr }` entries. `expr` is a SQL aggregate expression over the
      columns of the source, for example `SUM(amount)` or `SUM(amount) / COUNT(1)`. Spark resolves
      the expression of a measure against the columns of the source only. The expression cannot
      refer to a different measure by its name.

      Each dimension name and each measure name must be unique across the two lists.

    The definition does not declare the column types. When Spark creates the view, it analyzes an
    aggregation over the source. This aggregation groups by all dimensions and selects all
    dimensions and measures. Spark records the result types of this aggregation.

### Examples

```sql
CREATE TABLE orders (
    region STRING,
    order_date DATE,
    customer_id INT,
    amount DECIMAL(10, 2),
    returned BOOLEAN) USING parquet;

INSERT INTO orders VALUES
    ('east', DATE'2026-01-03', 1, 120.00, false),
    ('east', DATE'2026-01-03', 2,  80.00, true),
    ('east', DATE'2026-01-04', 1,  45.50, false),
    ('west', DATE'2026-01-03', 3, 300.00, false),
    ('west', DATE'2026-01-04', 3,  60.00, false),
    ('west', DATE'2026-01-04', 4,  99.99, true),
    ('west', DATE'2026-01-05', 5,  10.00, false),
    ('west', DATE'2026-01-05', 6,  40.00, false),
    ('west', DATE'2026-01-05', 3,  25.00, false);

-- Column names and comments, a view comment and table properties.
CREATE VIEW order_metrics
    (region COMMENT 'Sales region', order_date, order_count, revenue, customers, return_rate)
    WITH METRICS
    LANGUAGE YAML
    COMMENT 'Order metrics'
    TBLPROPERTIES ('team' = 'sales')
    AS $$
version: 0.1
source: orders
dimensions:
  - name: region
    expr: region
  - name: order_date
    expr: order_date
measures:
  - name: order_count
    expr: COUNT(1)
  - name: revenue
    expr: SUM(amount)
  - name: customers
    expr: COUNT(DISTINCT customer_id)
  - name: return_rate
    expr: AVG(CAST(returned AS INT))
$$;

-- Column types are derived from the source and the measure expressions.
DESCRIBE order_metrics;
+-----------+-------------+------------+
|col_name   |data_type    |comment     |
+-----------+-------------+------------+
|region     |string       |Sales region|
|order_date |date         |NULL        |
|order_count|bigint       |NULL        |
|revenue    |decimal(20,2)|NULL        |
|customers  |bigint       |NULL        |
|return_rate|double       |NULL        |
+-----------+-------------+------------+

DESCRIBE EXTENDED order_metrics;
+----------------------------+-----------------------------------------------------------------------+------------+
|col_name                    |data_type                                                              |comment     |
+----------------------------+-----------------------------------------------------------------------+------------+
|region                      |string                                                                 |Sales region|
|order_date                  |date                                                                   |NULL        |
|order_count                 |bigint                                                                 |NULL        |
|revenue                     |decimal(20,2)                                                          |NULL        |
|customers                   |bigint                                                                 |NULL        |
|return_rate                 |double                                                                 |NULL        |
|                            |                                                                       |            |
|# Detailed Table Information|                                                                       |            |
|Catalog                     |spark_catalog                                                          |            |
|Database                    |default                                                                |            |
|Table                       |order_metrics                                                          |            |
|...                         |                                                                       |            |
|Type                        |METRIC_VIEW                                                            |            |
|Comment                     |Order metrics                                                          |            |
|View Text                   |\nversion: 0.1\nsource: orders\ndimensions:\n  - name: region\n ...    |            |
|Language                    |YAML                                                                   |            |
|Table Properties            |[metric_view.from.name=orders, metric_view.from.type=ASSET, team=sales]|            |
+----------------------------+-----------------------------------------------------------------------+------------+

-- Measures at the grain of the GROUP BY. See the programming guide for the querying rules.
SELECT region,
       MEASURE(revenue) AS revenue,
       MEASURE(customers) AS customers,
       ROUND(MEASURE(return_rate), 2) AS return_rate
FROM order_metrics
GROUP BY region
ORDER BY revenue DESC;
+------+-------+---------+-----------+
|region|revenue|customers|return_rate|
+------+-------+---------+-----------+
|west  |534.99 |4        |0.17       |
|east  |245.50 |2        |0.33       |
+------+-------+---------+-----------+

-- A SQL query as the source, with a filter applied to every query.
CREATE VIEW kept_order_metrics
    WITH METRICS
    LANGUAGE YAML
    AS $$
version: 0.1
source: |
  SELECT o.*, CASE WHEN amount >= 100 THEN 'large' ELSE 'small' END AS size
  FROM orders o
filter: NOT returned
dimensions:
  - name: region
    expr: region
  - name: size
    expr: size
measures:
  - name: revenue
    expr: SUM(amount)
$$;

-- IF NOT EXISTS keeps the existing definition.
CREATE VIEW IF NOT EXISTS order_metrics WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: orders
measures:
  - name: revenue
    expr: SUM(amount)
$$;

```

### Related Statements

* [CREATE VIEW](sql-ref-syntax-ddl-create-view.html)
* [ALTER VIEW](sql-ref-syntax-ddl-alter-view.html)
* [DROP VIEW](sql-ref-syntax-ddl-drop-view.html)
* [DESCRIBE TABLE](sql-ref-syntax-aux-describe-table.html)
* [SHOW VIEWS](sql-ref-syntax-aux-show-views.html)
* [SHOW CREATE TABLE](sql-ref-syntax-aux-show-create-table.html)
* [Aggregate Functions](sql-ref-syntax-qry-select-aggregate.html)
