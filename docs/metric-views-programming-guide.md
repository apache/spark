---
layout: global
title: Metric Views Programming Guide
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

## What is a Metric View?

A metric view is a view that defines business metrics one time. Each metric is an aggregate expression over a source table or a source query. A query can ask for a metric at any level of detail, and the query does not repeat the aggregation.

The definition names the **dimensions** and the **measures**. A query can group and filter by a dimension, for example a region, a day or a product. A query can ask for a measure, for example revenue, the number of distinct customers or a return rate. A query reads a measure with the `MEASURE()` aggregate function. Spark then calculates the expression of the measure over the source rows, grouped by the `GROUP BY` of the query.

For example, `return_rate` is the number of returned orders divided by the number of all orders. Without a metric view, each report must repeat the expression `SUM(CAST(returned AS INT)) / COUNT(1)`. In a metric view, the definition contains the ratio one time, as a measure. `SELECT MEASURE(return_rate) FROM order_metrics` returns the rate for all orders. With `GROUP BY region`, the same query returns the rate of each region, calculated from the rows of that region. `COUNT(DISTINCT customer_id)` works in the same way, and counts each customer one time at the grain of the query.

A metric view is a catalog object, the same as other views. [`CREATE VIEW ... WITH METRICS LANGUAGE YAML`](sql-ref-syntax-ddl-create-metric-view.html) creates a metric view. `SHOW VIEWS` lists it, `DESCRIBE` describes it, and `DROP VIEW` drops it. A metric view stores no data. Spark rewrites each query into an aggregation over the source, and runs it as a usual Spark SQL query. Any client that sends SQL to Spark can query a metric view (see [From BI and JDBC Clients](#from-bi-and-jdbc-clients)).

Metric views are available since Spark 4.2.0.

## Quick Start

Create a table of orders and a metric view over the table. Then query the view with and without `GROUP BY`.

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

CREATE VIEW order_metrics
    WITH METRICS
    LANGUAGE YAML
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
```

Without a `GROUP BY`, Spark calculates each measure over all orders:

```sql
SELECT MEASURE(revenue) AS revenue, MEASURE(customers) AS customers FROM order_metrics;
+-------+---------+
|revenue|customers|
+-------+---------+
|780.49 |6        |
+-------+---------+
```

With a `GROUP BY` on a dimension, Spark calculates the same measures one time for each group:

```sql
SELECT region, MEASURE(revenue) AS revenue, MEASURE(customers) AS customers
FROM order_metrics
GROUP BY region
ORDER BY region;
+------+-------+---------+
|region|revenue|customers|
+------+-------+---------+
|east  |245.50 |2        |
|west  |534.99 |4        |
+------+-------+---------+
```

This query filters by one dimension and groups by a different dimension:

```sql
SELECT order_date, MEASURE(revenue) AS revenue, MEASURE(customers) AS customers
FROM order_metrics
WHERE region = 'west'
GROUP BY order_date
ORDER BY order_date;
+----------+-------+---------+
|order_date|revenue|customers|
+----------+-------+---------+
|2026-01-03|300.00 |1        |
|2026-01-04|159.99 |2        |
|2026-01-05|75.00  |3        |
+----------+-------+---------+
```

Customer 3 has orders on all three days. Each count for a day includes customer 3 one time. The count of 4 for the region also includes customer 3 one time. The counts are correct because each query calculates `COUNT(DISTINCT customer_id)` over its own groups.

## Key Concepts

### Source

The source is the relation that the measures aggregate. The source is one of these:

- The name of a table.
- The name of a view that is not a metric view.
- A SQL query.

A query source can join tables, add derived columns, or aggregate a different metric view (see [Modeling Patterns](#modeling-patterns)). The view does not show the columns of the source. A query sees only the dimensions and the measures.

### Dimensions

A dimension is a named expression over the source that is not an aggregate. A dimension can be a column, or an expression such as `date_format(order_date, 'yyyy-MM')`. A query can select, group by, filter on and order by the dimensions.

### Measures

A measure is a named aggregate expression over the source. Examples are `SUM(amount)`, `COUNT(DISTINCT customer_id)` and a ratio of aggregates such as `SUM(amount) / COUNT(1)`. A query reads a measure with `MEASURE(name)`, and only in an aggregation.

### Filter

The filter is an optional boolean expression over the source. Spark applies the filter to each query before the `WHERE` clause of the query. The filter can use source columns that are not dimensions. Thus the filter can remove rows from the view, and the view does not show the column.

### Grain

The grain of a query is the set of dimensions in its `GROUP BY`. Spark always calculates a measure at the grain of the query that calls `MEASURE()`. Spark replaces each `MEASURE(name)` in the `SELECT` list with the expression of the measure. The aggregation then runs over the source rows, grouped by the `GROUP BY` of the query. For example, Spark runs `SELECT region, MEASURE(revenue) FROM order_metrics GROUP BY region` as `SELECT region, SUM(amount) FROM orders GROUP BY region`. `EXPLAIN` shows this plan.

For an outer query, the output of `MEASURE()` is a column, the same as other columns. If the outer query aggregates this column again, Spark does arithmetic on the inner result. Spark does not calculate the measure again. This example shows the rate of each region, and then the average of these rates:

```sql
SELECT region, ROUND(MEASURE(return_rate), 2) AS return_rate
FROM order_metrics
GROUP BY region
ORDER BY region;
+------+-----------+
|region|return_rate|
+------+-----------+
|east  |0.33       |
|west  |0.17       |
+------+-----------+

SELECT ROUND(AVG(return_rate), 2) AS average_of_region_rates
FROM (SELECT region, MEASURE(return_rate) AS return_rate
      FROM order_metrics
      GROUP BY region);
+-----------------------+
|average_of_region_rates|
+-----------------------+
|0.25                   |
+-----------------------+
```

The average of the two rates for the regions is 0.25. The rate for all orders is 0.22, which is two returned orders out of nine. The two numbers are different because west has twice as many orders as east. Thus the lower rate of west has a larger effect on the rate for all orders. To get the correct value, ask for the measure at the grain of the report. Do not calculate the measure at a more detailed grain and then aggregate the results.

```sql
SELECT ROUND(MEASURE(return_rate), 2) AS return_rate FROM order_metrics;
+-----------+
|return_rate|
+-----------+
|0.22       |
+-----------+
```

## Defining a Metric View

`CREATE VIEW ... WITH METRICS LANGUAGE YAML` creates a metric view. The body is a YAML document in a dollar-quoted string, `$$ ... $$`. The document has these keys:

- `version`, with the value `0.1`.
- `source`.
- `filter`, which is optional.
- `dimensions`, a list of entries. Each entry has a `name` and an `expr`.
- `measures`, a list of entries. Each entry has a `name` and an `expr`.

The [reference page](sql-ref-syntax-ddl-create-metric-view.html) describes each key. The columns of the view are the dimensions, then the measures. Spark sets the column types when it creates the view, from the result types of the expressions. For example, `COUNT` gives `BIGINT`, `SUM` of a `DECIMAL(10, 2)` gives `DECIMAL(20, 2)`, and `AVG` gives `DOUBLE`.

```sql
DESCRIBE order_metrics;
+-----------+-------------+-------+
|col_name   |data_type    |comment|
+-----------+-------------+-------+
|region     |string       |NULL   |
|order_date |date         |NULL   |
|order_count|bigint       |NULL   |
|revenue    |decimal(20,2)|NULL   |
|customers  |bigint       |NULL   |
|return_rate|double       |NULL   |
+-----------+-------------+-------+
```

### A Table as the Source

The view in the Quick Start uses the name of a table as the source. The source can be a qualified name, for example `spark_catalog.default.orders`. A persistent metric view cannot read a temporary view or a session variable. This rule is the same as for other persistent views, because the definition stays after the session ends.

### A SQL Query as the Source, with a Filter

With a query source, the definition can add columns that the table does not have. A filter removes rows from all queries. In this example, the source gives each order the size `large` or `small`, and the filter removes the returned orders:

```sql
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

SELECT region, size, MEASURE(revenue) AS revenue
FROM kept_order_metrics
GROUP BY region, size
ORDER BY region, size;
+------+-----+-------+
|region|size |revenue|
+------+-----+-------+
|east  |large|120.00 |
|east  |small|45.50  |
|west  |large|300.00 |
|west  |small|135.00 |
+------+-----+-------+
```

The YAML `|` block scalar keeps a query on multiple lines easy to read. `returned` is not a dimension. Thus no query can select `returned`, but the filter can use it.

### Column Names, Comments and Properties

The statement accepts the same clauses as other `CREATE VIEW` statements:

- A column list gives new names to the columns of the view, in the order of the definition: the dimensions, then the measures. The column list can also give a comment for each column.
- `COMMENT` gives a description of the view.
- `TBLPROPERTIES` adds metadata.

A query uses the names from the column list.

```sql
CREATE VIEW sales_metrics
    (sales_region COMMENT 'Region of the order', order_date, orders, revenue)
    WITH METRICS
    LANGUAGE YAML
    COMMENT 'Order counts and revenue by region and day'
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
$$;

DESCRIBE sales_metrics;
+------------+-------------+-------------------+
|col_name    |data_type    |comment            |
+------------+-------------+-------------------+
|sales_region|string       |Region of the order|
|order_date  |date         |NULL               |
|orders      |bigint       |NULL               |
|revenue     |decimal(20,2)|NULL               |
+------------+-------------+-------------------+

SELECT sales_region, MEASURE(orders) AS orders FROM sales_metrics GROUP BY sales_region ORDER BY sales_region;
+------------+------+
|sales_region|orders|
+------------+------+
|east        |3     |
|west        |6     |
+------------+------+
```

## Querying Metric Views

### In SQL

A query over a metric view is an aggregate query. These rules come from the rewrite in [Grain](#grain):

- Read a measure with `MEASURE(name)` in the `SELECT` list. `MEASURE(name)` can be part of a different expression, for example `ROUND(MEASURE(return_rate), 2)`. A query cannot select a measure by its name alone. A query also cannot use `SELECT *`.
- Each dimension in the `SELECT` list must be in the `GROUP BY` clause. `GROUP BY ALL` also works. A query that has only `MEASURE()` calls does not need a `GROUP BY` clause.
- Use `WHERE` to filter on dimensions. Source columns that are not dimensions are not part of the view. To filter on such a column, use the `filter` key of the view or a query source.
- To filter or sort on a measure, give the measure an alias in the `SELECT` list. Then use the alias in `HAVING` and `ORDER BY`. `ORDER BY` also accepts the position of the column, for example `ORDER BY 2`. Spark does not resolve `MEASURE()` in `WHERE`, `HAVING` or `ORDER BY`.
- `COUNT(*)` counts the source rows after the filter of the view. `COUNT(*)` does not use `MEASURE()`.
- A query cannot join a metric view with a different relation. First aggregate the metric view in a subquery or a common table expression. Then join the result.
- `MEASURE()` applies only to the measures of a metric view. It does not apply to a column of a table or of a view of a different type.

```sql
-- HAVING and ORDER BY use the alias.
SELECT region, MEASURE(revenue) AS revenue
FROM order_metrics
GROUP BY region
HAVING revenue > 300
ORDER BY revenue DESC;
+------+-------+
|region|revenue|
+------+-------+
|west  |534.99 |
+------+-------+

-- Aggregate first, then join.
WITH by_region AS (
    SELECT region, MEASURE(revenue) AS revenue
    FROM order_metrics
    GROUP BY region)
SELECT r.region, r.revenue, o.customer_id
FROM by_region r JOIN orders o ON r.region = o.region AND o.returned
ORDER BY r.region;
+------+-------+-----------+
|region|revenue|customer_id|
+------+-------+-----------+
|east  |245.50 |2          |
|west  |534.99 |4          |
+------+-------+-----------+

-- Dimensions alone, and the source row count.
SELECT region FROM order_metrics GROUP BY region ORDER BY region;
+------+
|region|
+------+
|east  |
|west  |
+------+

SELECT COUNT(*) AS source_rows FROM order_metrics;
+-----------+
|source_rows|
+-----------+
|9          |
+-----------+
```

### In Python

`spark.table()` returns a DataFrame over the metric view. To use `MEASURE()`, use a SQL expression: `F.expr` in `agg`, or `selectExpr`. The SQL rules also apply in Python:

- A measure needs `MEASURE()` in an aggregation.
- A filter on a dimension goes in `where` before the aggregation.
- A filter on a measure goes in `where` after the aggregation, on the alias.

```python
from pyspark.sql import functions as F

metrics = spark.table("order_metrics")
metrics.columns
# ['region', 'order_date', 'order_count', 'revenue', 'customers', 'return_rate']

metrics.groupBy("region").agg(
    F.expr("MEASURE(revenue)").alias("revenue"),
    F.expr("MEASURE(customers)").alias("customers"),
).orderBy("region").show()
# +------+-------+---------+
# |region|revenue|customers|
# +------+-------+---------+
# |  east| 245.50|        2|
# |  west| 534.99|        4|
# +------+-------+---------+

metrics.selectExpr("MEASURE(revenue) AS revenue", "MEASURE(customers) AS customers").show()
# +-------+---------+
# |revenue|customers|
# +-------+---------+
# | 780.49|        6|
# +-------+---------+

# A dimension filter before the aggregation.
metrics.where(F.col("region") == "west").groupBy("order_date").agg(
    F.expr("MEASURE(revenue)").alias("revenue")
).orderBy("order_date").show()
# +----------+-------+
# |order_date|revenue|
# +----------+-------+
# |2026-01-03| 300.00|
# |2026-01-04| 159.99|
# |2026-01-05|  75.00|
# +----------+-------+

# A measure filter after the aggregation, on the alias.
metrics.groupBy("region").agg(F.expr("MEASURE(revenue)").alias("revenue")).where(F.col("revenue") > 300).show()
# +------+-------+
# |region|revenue|
# +------+-------+
# |  west| 534.99|
# +------+-------+

metrics.count()
# 9
```

`metrics.show()` and `metrics.select("revenue")` fail, the same as `SELECT *` and a measure without `MEASURE()` in SQL. Spark rejects `metrics.filter(F.expr("MEASURE(revenue) > 300"))`, the same as `MEASURE()` in a SQL `WHERE` clause.

### From BI and JDBC Clients

A metric view needs only SQL. Thus any client that sends SQL to Spark can use a metric view. Examples are `spark-sql`, the Thrift JDBC/ODBC server, Spark Connect, and a custom SQL query in a BI tool. Dashboards that group by different dimensions send queries of the same shape, `SELECT ... MEASURE(...) ... GROUP BY ...`. Each query gets the measure at its own grain.

The YAML body uses indentation. If you use Beeline, write the definition in the YAML flow style. Beeline removes the whitespace at the start of each line when it reads a statement from a file (`-f`) or from its prompt:

```sql
CREATE VIEW revenue_by_region WITH METRICS LANGUAGE YAML AS
$${version: 0.1, source: orders, dimensions: [{name: region, expr: region}], measures: [{name: revenue, expr: SUM(amount)}]}$$;
```

## Modeling Patterns

### Ratios and Rates as Single Measures

Put a ratio in one measure, as a ratio of aggregates. Then each grain calculates the ratio from the totals of that grain. The definition can also round the value. `ROUND(SUM(amount) / COUNT(1), 2)` gives `avg_order_value` the type `DECIMAL(21, 2)`. Without `ROUND`, the division gives a wider decimal type. This definition replaces the view from the Quick Start, so drop that view first (see [Changing a Definition](#changing-a-definition)).

```sql
DROP VIEW order_metrics;

CREATE VIEW order_metrics
    WITH METRICS
    LANGUAGE YAML
    AS $$
version: 0.1
source: orders
dimensions:
  - name: region
    expr: region
  - name: order_date
    expr: order_date
  - name: order_month
    expr: date_format(order_date, 'yyyy-MM')
  - name: weekday
    expr: date_format(order_date, 'EEE')
measures:
  - name: order_count
    expr: COUNT(1)
  - name: revenue
    expr: SUM(amount)
  - name: customers
    expr: COUNT(DISTINCT customer_id)
  - name: return_rate
    expr: AVG(CAST(returned AS INT))
  - name: avg_order_value
    expr: ROUND(SUM(amount) / COUNT(1), 2)
  - name: revenue_per_customer
    expr: ROUND(SUM(amount) / COUNT(DISTINCT customer_id), 2)
$$;

SELECT region, MEASURE(avg_order_value) AS avg_order_value, MEASURE(revenue_per_customer) AS revenue_per_customer
FROM order_metrics
GROUP BY region
ORDER BY region;
+------+---------------+--------------------+
|region|avg_order_value|revenue_per_customer|
+------+---------------+--------------------+
|east  |81.83          |122.75              |
|west  |89.17          |133.75              |
+------+---------------+--------------------+
```

The expression of a measure can refer to the columns of the source, but not to other measures. Thus `revenue_per_customer` repeats `SUM(amount)` and does not refer to `revenue`.

### Date Dimensions

A dimension can be any expression that is not an aggregate. Thus the view can show a date column at different calendar grains, without a query source. The definition in [Ratios and Rates as Single Measures](#ratios-and-rates-as-single-measures) adds `order_month` and `weekday` from `order_date`.

```sql
SELECT weekday, MEASURE(order_count) AS orders, MEASURE(avg_order_value) AS avg_order_value
FROM order_metrics
GROUP BY weekday
ORDER BY weekday;
+-------+------+---------------+
|weekday|orders|avg_order_value|
+-------+------+---------------+
|Mon    |3     |25.00          |
|Sat    |3     |166.67         |
|Sun    |3     |68.50          |
+-------+------+---------------+

SELECT order_month, MEASURE(revenue) AS revenue, MEASURE(revenue_per_customer) AS revenue_per_customer
FROM order_metrics
GROUP BY order_month;
+-----------+-------+--------------------+
|order_month|revenue|revenue_per_customer|
+-----------+-------+--------------------+
|2026-01    |780.49 |130.08              |
+-----------+-------+--------------------+
```

### Derived Dimensions in a SQL Source

If a dimension needs more than an expression over one row, put it in a query source. Examples are a join to a lookup table and a window over the source. The `size` column in [kept_order_metrics](#a-sql-query-as-the-source-with-a-filter) is an example.

### A Metric View over a Metric View

A query source can aggregate a different metric view with `MEASURE()`. The source cannot be the name of a metric view. Use this pattern to define metrics about groups, for example the average revenue of a region. The source sets the inner grain, and the outer measures aggregate over the groups:

```sql
CREATE VIEW region_metrics
    WITH METRICS
    LANGUAGE YAML
    AS $$
version: 0.1
source: |
  SELECT region, MEASURE(revenue) AS revenue, MEASURE(customers) AS customers
  FROM order_metrics
  GROUP BY region
measures:
  - name: regions
    expr: COUNT(1)
  - name: avg_region_revenue
    expr: ROUND(AVG(revenue), 2)
  - name: max_region_customers
    expr: MAX(customers)
$$;

SELECT MEASURE(regions) AS regions,
       MEASURE(avg_region_revenue) AS avg_region_revenue,
       MEASURE(max_region_customers) AS max_region_customers
FROM region_metrics;
+-------+------------------+--------------------+
|regions|avg_region_revenue|max_region_customers|
+-------+------------------+--------------------+
|2      |390.25            |4                   |
+-------+------------------+--------------------+
```

## Lifecycle

### Changing a Definition

To change the YAML, replace the view with `CREATE OR REPLACE VIEW ... WITH METRICS`. To replace an existing view with `OR REPLACE`, the catalog must implement `ViewCatalog`. In the session catalog (`spark_catalog`), drop the view and create it again:

```sql
DROP VIEW order_metrics;

CREATE VIEW order_metrics
    WITH METRICS
    LANGUAGE YAML
    AS $$
version: 0.1
source: orders
dimensions:
  - name: region
    expr: region
measures:
  - name: revenue
    expr: SUM(amount)
$$;
```

### Inspecting a Definition

`DESCRIBE EXTENDED` shows these items:

- The type of the view, `METRIC_VIEW`.
- The YAML document, as `View Text`.
- Properties that record the source and the filter.

The [reference page](sql-ref-syntax-ddl-create-metric-view.html#examples) shows the output. `SHOW CREATE TABLE` does not support metric views. To read a definition, use `View Text`.

### Renaming, Properties and Dropping

`ALTER VIEW ... RENAME TO`, `SET TBLPROPERTIES` and `UNSET TBLPROPERTIES` work the same as for other views. To change the definition, see [Changing a Definition](#changing-a-definition). `DROP VIEW` removes the view. A metric view has no data, so `DROP VIEW` removes only the definition.

```sql
ALTER VIEW order_metrics SET TBLPROPERTIES ('team' = 'finance');
ALTER VIEW order_metrics RENAME TO order_metrics_2026;

SELECT region, MEASURE(revenue) AS revenue FROM order_metrics_2026 GROUP BY region ORDER BY region;
+------+-------+
|region|revenue|
+------+-------+
|east  |245.50 |
|west  |534.99 |
+------+-------+

SHOW VIEWS LIKE 'order_metrics*';
+---------+------------------+-----------+
|namespace|viewName          |isTemporary|
+---------+------------------+-----------+
|default  |order_metrics_2026|false      |
+---------+------------------+-----------+

DROP VIEW order_metrics_2026;
```
