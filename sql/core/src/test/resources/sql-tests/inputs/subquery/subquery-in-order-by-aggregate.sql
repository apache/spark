--ONLY_IF spark
-- Tests correlated subqueries in the aggregate functions of an ORDER BY over an aggregation,
-- whose outer references name input columns of the aggregation that are not in the SELECT list.

-- The single-pass resolver does not resolve all outer references to the input of an aggregation
-- in HAVING or ORDER BY the way the fixed-point analyzer does yet, so these cases run with the
-- fixed-point analyzer only.
--SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false
--SET spark.sql.analyzer.singlePassResolver.dualRunWithLegacy=false

CREATE TEMPORARY VIEW orders(id, store, region, qty, amount) AS VALUES
  (1, 1, 'eu', 2, CAST(1.00 AS DECIMAL(10, 2))),
  (2, 1, 'us', 3, CAST(2.00 AS DECIMAL(10, 2))),
  (3, 2, 'eu', 5, CAST(3.00 AS DECIMAL(10, 2))),
  (4, 2, NULL, 1, CAST(4.00 AS DECIMAL(10, 2)));

CREATE TEMPORARY VIEW fx(region, w, rate) AS VALUES
  ('eu', 2, CAST(1.10 AS DECIMAL(6, 2))),
  ('us', 3, CAST(2.00 AS DECIMAL(6, 2)));

-- A grouping column that is not in the SELECT list.
SELECT store FROM orders o
GROUP BY store, region
ORDER BY sum(amount * (SELECT max(rate) FROM fx WHERE fx.region = o.region)) NULLS FIRST, store
LIMIT 2;

-- The same grouping column in the SELECT list.
SELECT store, region FROM orders o
GROUP BY store, region
ORDER BY sum(amount * (SELECT max(rate) FROM fx WHERE fx.region = o.region)) NULLS FIRST, store
LIMIT 2;

-- A column that is neither grouped nor selected.
SELECT store FROM orders o
GROUP BY store
ORDER BY sum(CASE WHEN EXISTS (SELECT 1 FROM fx WHERE fx.region = o.region) THEN 0 ELSE amount END) DESC;

SELECT store FROM orders o
GROUP BY store
ORDER BY sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region)) DESC;

SELECT store FROM orders o
GROUP BY store
ORDER BY store + sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region AND fx.w > store))
  DESC NULLS LAST;

-- A struct field.
SELECT store FROM (SELECT *, named_struct('r', region) AS info FROM orders) o
GROUP BY store
ORDER BY sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.info.r)) DESC;

-- An input column that has the name of an alias in the SELECT list.
SELECT store, sum(qty) AS qty FROM orders o
GROUP BY store
ORDER BY max((SELECT max(w) FROM fx WHERE fx.w > qty)) NULLS FIRST, store;

-- A selected grouping column whose name is ambiguous among the input of the aggregation.
SELECT o.store, o.qty FROM orders o CROSS JOIN (SELECT 0 AS qty) p
GROUP BY o.store, o.qty
ORDER BY sum((SELECT max(w) FROM fx WHERE w > qty)) NULLS FIRST, o.store;

SELECT o.store, o.qty FROM orders o CROSS JOIN (SELECT 0 AS qty) p
GROUP BY o.store, o.qty
HAVING sum((SELECT max(w) FROM fx WHERE w > qty)) > 0;

-- GROUP BY ROLLUP.
SELECT store FROM orders o
GROUP BY ROLLUP(store)
ORDER BY sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region)) DESC, store;

-- With grouping sets, the outer reference resolves to the grouping column, like a column of the
-- aggregate function in the ORDER BY does, with or without the column in the SELECT list.
SELECT store FROM orders o
GROUP BY ROLLUP(store, region)
ORDER BY sum(amount * (SELECT max(rate) FROM fx WHERE fx.region = o.region)) NULLS FIRST, store;

SELECT store, region FROM orders o
GROUP BY ROLLUP(store, region)
ORDER BY sum(amount * (SELECT max(rate) FROM fx WHERE fx.region = o.region)) NULLS FIRST, store,
  region;

SELECT store, region FROM orders o
GROUP BY ROLLUP(store, region)
ORDER BY sum(amount * CASE region WHEN 'eu' THEN 1.10 WHEN 'us' THEN 2.00 END) NULLS FIRST, store,
  region;

-- ORDER BY over HAVING.
SELECT store FROM orders o
GROUP BY store
HAVING store > 0
ORDER BY sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region));

SELECT store, count(*) FROM orders o
GROUP BY store
HAVING count(*) > 1
ORDER BY sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region));

-- The same subqueries in HAVING.
SELECT store FROM orders o
GROUP BY store
HAVING sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region)) > 10;

SELECT store FROM orders o
GROUP BY store
HAVING sum(CASE WHEN EXISTS (SELECT 1 FROM fx WHERE fx.region = o.region) THEN 0 ELSE amount END) > 0;

-- A column that is neither grouped nor in an aggregate function is not allowed.
SELECT store FROM orders o
GROUP BY store
ORDER BY (SELECT max(rate) FROM fx WHERE fx.region = o.region);

SELECT store FROM orders o
GROUP BY store
ORDER BY EXISTS (SELECT 1 FROM fx WHERE fx.region = o.region);

SELECT store FROM orders o
GROUP BY store
ORDER BY region;

-- A name that is ambiguous among the input of the aggregation and not selected.
SELECT o.store FROM orders o CROSS JOIN (SELECT 0 AS qty) p
GROUP BY o.store, o.qty
ORDER BY sum((SELECT max(w) FROM fx WHERE w > qty));

-- A correlated subquery outside an aggregate function is not allowed in ORDER BY.
SELECT store, region FROM orders o
ORDER BY (SELECT max(rate) FROM fx WHERE fx.region = o.region);

-- An input column of the aggregation takes precedence over a session variable of the same name.
DECLARE VARIABLE id INT DEFAULT 2;

SELECT store FROM orders o
GROUP BY store
ORDER BY sum(amount * (SELECT max(rate) FROM fx WHERE fx.w > id)) NULLS FIRST, store;

SELECT store FROM orders o
GROUP BY store
ORDER BY (SELECT max(rate) FROM fx WHERE fx.w > id);

SELECT store FROM orders o
GROUP BY store
ORDER BY (SELECT max(rate) FROM fx WHERE fx.w > session.id), store;

DROP TEMPORARY VARIABLE id;

DECLARE VARIABLE qty INT DEFAULT 100;

SELECT o.store, o.qty FROM orders o CROSS JOIN (SELECT 0 AS qty) p
GROUP BY o.store, o.qty
HAVING sum((SELECT max(w) FROM fx WHERE w > qty)) > 0;

-- With grouping sets, a HAVING subquery can still resolve an ambiguous name to a variable.
SELECT o.store, o.qty FROM orders o CROSS JOIN (SELECT 0 AS qty) p
GROUP BY ROLLUP(o.store, o.qty)
HAVING (SELECT max(w) FROM fx WHERE w > qty) > 0;

DROP TEMPORARY VARIABLE qty;
