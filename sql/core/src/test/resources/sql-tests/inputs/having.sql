create temporary view hav as select * from values
  ("one", 1),
  ("two", 2),
  ("three", 3),
  ("one", 5)
  as hav(k, v);

-- having clause
SELECT k, sum(v) FROM hav GROUP BY k HAVING sum(v) > 2;

-- having condition contains grouping column
SELECT count(k) FROM hav GROUP BY v + 1 HAVING v + 1 = 2;

-- invalid having condition contains grouping column
SELECT count(k) FROM hav GROUP BY v HAVING v = array(1);

-- SPARK-11032: resolve having correctly
SELECT MIN(t.v) FROM (SELECT * FROM hav WHERE v > 0) t HAVING(COUNT(1) > 0);

-- SPARK-20329: make sure we handle timezones correctly
SELECT a + b FROM VALUES (1L, 2), (3L, 4) AS T(a, b) GROUP BY a + b HAVING a + b > 1;

-- SPARK-31519: Cast in having aggregate expressions returns the wrong result
SELECT SUM(a) AS b, CAST('2020-01-01' AS DATE) AS fake FROM VALUES (1, 10), (2, 20) AS T(a, b) GROUP BY b HAVING b > 10;

-- SPARK-31663: Grouping sets with having clause returns the wrong result
SELECT SUM(a) AS b FROM VALUES (1, 10), (2, 20) AS T(a, b) GROUP BY GROUPING SETS ((b), (a, b)) HAVING b > 10;
SELECT SUM(a) AS b FROM VALUES (1, 10), (2, 20) AS T(a, b) GROUP BY CUBE(a, b) HAVING b > 10;
SELECT SUM(a) AS b FROM VALUES (1, 10), (2, 20) AS T(a, b) GROUP BY ROLLUP(a, b) HAVING b > 10;

-- SPARK-33131: Grouping sets with having clause can not resolve qualified col name.
SELECT c1 FROM VALUES (1, 2) as t(c1, c2) GROUP BY GROUPING SETS(t.c1) HAVING t.c1 = 1;
SELECT c1 FROM VALUES (1, 2) as t(c1, c2) GROUP BY CUBE(t.c1) HAVING t.c1 = 1;
SELECT c1 FROM VALUES (1, 2) as t(c1, c2) GROUP BY ROLLUP(t.c1) HAVING t.c1 = 1;
SELECT c1 FROM VALUES (1, 2) as t(c1, c2) GROUP BY t.c1 HAVING t.c1 = 1;

-- SPARK-28386: Resolve ORDER BY agg function with HAVING clause, while the agg function presents on SELECT list
SELECT k, sum(v) FROM hav GROUP BY k HAVING sum(v) > 2 ORDER BY sum(v);

-- SPARK-28386: Resolve ORDER BY agg function with HAVING clause, while the agg function does not present on SELECT list
SELECT k, sum(v) FROM hav GROUP BY k HAVING sum(v) > 2 ORDER BY avg(v);

-- SPARK-52385: Remove TempResolvedColumns from InheritAnalysisRules name
SELECT sum(v) FROM hav HAVING avg(try_add(v, 1)) = 1;
SELECT sum(v) FROM hav HAVING sum(try_add(v, 1)) = 1;
SELECT sum(v) FROM hav HAVING sum(ifnull(v, 1)) = 1;
SELECT sum(v) FROM hav GROUP BY ALL HAVING sum(ifnull(v, 1)) = 1;
SELECT sum(v) FROM hav GROUP BY v HAVING sum(ifnull(v, 1)) = 1;
SELECT v + 1 FROM hav GROUP BY ALL HAVING avg(try_add(v, 1)) = 1;
SELECT v + 1 FROM hav GROUP BY ALL HAVING avg(try_add(v, 1) + 1) = 1;
SELECT sum(v) FROM hav GROUP BY ifnull(v, 1) + 1 order by ifnull(v, 1) + 1;

-- HAVING condition should prefer table columns over aliases
SELECT 1 AS `2`, 2 FROM VALUES (2) t (`2`) GROUP BY `2` HAVING `2` > 2;
SELECT 2, 1 AS `2` FROM VALUES (2) t (`2`) GROUP BY `2` HAVING `2` > 2;
SELECT 1 AS `2` FROM VALUES (2) t (`2`) GROUP BY `2` HAVING `2` > 2;
SELECT 2 FROM VALUES (2) t (`2`) GROUP BY `2` HAVING `2` > 2;

-- HAVING condition is resolved as a semantically equivalent to one in the SELECT list
SELECT SUM(v) + 1 FROM hav HAVING SUM(v) + 1;
SELECT 1 + SUM(v) FROM hav HAVING SUM(v) + 1;
SELECT SUM(v) + 1 FROM hav HAVING 1 + SUM(v);
SELECT MAX(v) + SUM(v) FROM hav HAVING SUM(v) + MAX(v);
SELECT SUM(v) + 1 + MIN(v) FROM hav HAVING 1 + 1 + 1 + MIN(v) + 1 + SUM(v);

-- HAVING with outer reference to alias in outer project list
SELECT col1 AS alias
FROM values(1)
GROUP BY col1
HAVING (
    SELECT col1 = 1
);

SELECT col1 AS alias
FROM values(named_struct('a', 1))
GROUP BY col1
HAVING (
    SELECT col1.a = 1
);

SELECT col1 AS alias
FROM values(array(1))
GROUP BY col1
HAVING (
    SELECT col1[0] = 1
);

SELECT col1 AS alias
FROM values(map('a', 1))
GROUP BY col1
HAVING (
    SELECT col1[0] = 1
);

-- Missing attribute (col2) in HAVING is added only once
SELECT col1 FROM VALUES(1,2) GROUP BY col1, col2 HAVING col2 = col2;
SELECT col1 AS a, a AS b FROM VALUES(1,2) GROUP BY col1, col2 HAVING col2 = col2;

-- Replacing Having condition with alias from below
SELECT col1, col1 AS a FROM VALUES(1) GROUP BY col1 HAVING col1 > 0;
SELECT col1 AS a, col1 FROM VALUES(1) GROUP BY col1 HAVING col1 > 0;
SELECT make_date(col1, col2, col3) AS a, a AS b FROM VALUES(1,2,3) GROUP BY make_date(col1, col2, col3) HAVING make_date(col1, col2, col3) > '2025-01-01';
SELECT 1 AS a, 1 / a AS b, ZEROIFNULL(SUM(col1)) FROM VALUES(1) GROUP BY 1 HAVING ZEROIFNULL(SUM(col1)) > 0;
SELECT col1 AS a, SUM(col2) AS b, CASE WHEN col1 = 1 THEN 1 END AS c FROM VALUES(1,2) GROUP BY col1 HAVING CASE WHEN col1 = 1 THEN 1 END = 1;

-- Deduplicate expressions before adding them to Aggregate
SELECT col1 FROM VALUES(1,2) GROUP BY col1 HAVING MAX(col2) == (SELECT 1 WHERE MAX(col2) = 1);
SELECT col1 FROM VALUES(1,2) GROUP BY col1 HAVING (SELECT 1 WHERE MAX(col2) = 1) == MAX(col2);
SELECT col1 FROM VALUES(1,2) GROUP BY col1 HAVING (SELECT 1 WHERE MAX(col2) = 1) == (SELECT 1 WHERE MAX(col2) = 1);
SELECT col1 FROM VALUES(1,2) GROUP BY col1 HAVING bool_or(col2 = 1) AND bool_or(col2 = 1);
SELECT 1 GROUP BY COALESCE(1, 1) HAVING COALESCE(1, 1) = 1  OR COALESCE(1, 1) IS NOT NULL;
SELECT col1 FROM VALUES (1) t1 GROUP BY col1 HAVING (
    SELECT MAX(t2.col1) FROM VALUES (1) t2 WHERE t2.col1 == MAX(t1.col1) GROUP BY t2.col1 HAVING (
        SELECT t3.col1 FROM VALUES (1) t3 WHERE t3.col1 == MAX(t2.col1)
    )
);

-- HAVING name resolution should prioritize table columns when referencing outer ones
CREATE TEMPORARY VIEW hav_outer AS SELECT * FROM VALUES (1, 2), (3, 4) AS hav_outer(col1, col2);
SELECT col2 FROM hav_outer GROUP BY col1, col2 HAVING (SELECT col1);
-- Outer reference in a comparison, in EXISTS and IN subqueries, and under an aggregate.
SELECT col2 FROM hav_outer GROUP BY col1, col2 HAVING (SELECT col1) > 1;
SELECT col2 FROM hav_outer GROUP BY col1, col2 HAVING EXISTS (SELECT col1);
SELECT col2 FROM hav_outer GROUP BY col1, col2 HAVING col2 IN (SELECT col1 + 1);
SELECT col2 FROM hav_outer GROUP BY col2 HAVING (SELECT max(col1)) > 1;
-- The referenced table column has to be a grouping column.
SELECT col2 FROM hav_outer GROUP BY col2 HAVING (SELECT col1);

DROP VIEW hav_outer;

-- An ungrouped or ambiguous HAVING / ORDER BY column of the aggregate's input does not resolve to a
-- same-named outer column, SQL function parameter or session variable.
CREATE OR REPLACE TEMPORARY VIEW hav_stores AS SELECT *, named_struct('status', status) AS info
FROM VALUES (1, 'open'), (2, 'closed'), (3, 'open') AS t(store_id, status);
CREATE OR REPLACE TEMPORARY VIEW hav_orders AS SELECT *, named_struct('status', status) AS info
FROM VALUES (10, 1, 'shipped'), (11, 1, 'open'), (12, 2, 'open'), (13, 3, 'shipped')
AS t(order_id, store_id, status);
CREATE OR REPLACE TEMPORARY VIEW hav_shipments AS SELECT * FROM VALUES
(10, 'done'), (11, 'done'), (12, 'done'), (13, 'done') AS t(order_id, status);
-- `status` in the function body is rejected when the function is created.
CREATE TEMPORARY FUNCTION hav_open_sum(status STRING) RETURNS BIGINT
RETURN (SELECT sum(store_id) FROM hav_orders HAVING status = 'open');
CREATE OR REPLACE TEMPORARY FUNCTION hav_open_sum_qualified(status STRING) RETURNS BIGINT
RETURN (SELECT sum(store_id) FROM hav_orders HAVING hav_open_sum_qualified.status = 'open');

SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT store_id FROM hav_orders GROUP BY store_id HAVING status = 'open');
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT store_id FROM hav_orders GROUP BY store_id HAVING info.status = 'open');
SELECT s.store_id FROM hav_stores s WHERE EXISTS (SELECT o.order_id FROM hav_orders o WHERE o.store_id = s.store_id GROUP BY o.order_id HAVING status = 'open');
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id HAVING status = 'open');
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id, o.status, sh.status HAVING status = 'open');
-- Valid: a table- or function-qualified outer name, a grouped column, an aggregate argument.
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT store_id FROM hav_orders GROUP BY store_id HAVING s.status = 'open');
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT store_id FROM hav_orders GROUP BY store_id, status HAVING status = 'open');
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT store_id FROM hav_orders GROUP BY store_id HAVING max(status) = 'open');
SELECT hav_open_sum_qualified('open'), hav_open_sum_qualified('closed');

DECLARE OR REPLACE VARIABLE status STRING DEFAULT 'open';
DECLARE OR REPLACE VARIABLE colname STRING DEFAULT 'status';
SELECT store_id FROM hav_orders GROUP BY store_id HAVING status = 'open';
SELECT store_id FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
-- An ambiguous name, in HAVING and in ORDER BY.
SELECT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id HAVING status = 'open';
SELECT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id ORDER BY status, o.store_id;
-- ORDER BY and SORT BY over the operators that the query block adds above its aggregation.
SELECT store_id FROM hav_orders GROUP BY store_id HAVING count(*) > 0 ORDER BY status, store_id;
SELECT store_id FROM hav_orders GROUP BY store_id HAVING count(*) > 0 SORT BY status, store_id;
SELECT DISTINCT store_id FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
SELECT store_id, rank() OVER (ORDER BY store_id) AS r FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
SELECT store_id, rank() OVER (ORDER BY store_id) AS r FROM hav_orders GROUP BY store_id QUALIFY r > 0 ORDER BY status, store_id;
SELECT store_id, explode(array(1)) AS e FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
SELECT DISTINCT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id ORDER BY status, o.store_id;
SELECT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id HAVING count(*) > 0 ORDER BY status, o.store_id;
-- A correlated subquery in such an ORDER BY, whose `status` is not a column of the subquery. The
-- single-pass resolver still resolves such a name to the variable, so these test the fixed-point
-- analyzer.
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;
SELECT DISTINCT store_id FROM hav_orders GROUP BY store_id ORDER BY (SELECT max(u.v) FROM VALUES (1) AS u(v) WHERE status = 'open'), store_id;
SELECT store_id FROM hav_orders GROUP BY store_id HAVING count(*) > 0 ORDER BY (SELECT max(u.v) FROM VALUES (1) AS u(v) WHERE status = 'open'), store_id;
RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;
-- A lateral column alias or a SQL function call puts a Project over the aggregation.
SELECT store_id AS s, s + 1 AS t FROM hav_orders GROUP BY store_id ORDER BY status, 1;
SELECT store_id AS s, s + 1 AS t, rank() OVER (ORDER BY store_id) AS r FROM hav_orders GROUP BY store_id ORDER BY status, r;
CREATE OR REPLACE TEMPORARY FUNCTION hav_plus_one(x INT) RETURNS INT RETURN x + 1;
SELECT store_id, hav_plus_one(store_id) AS p FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
-- An ORDER BY name that an IDENTIFIER clause builds from a variable.
SELECT store_id AS s FROM hav_orders GROUP BY store_id HAVING count(*) > 0 ORDER BY store_id, IDENTIFIER(colname);
-- A partitioning hint in the SELECT clause puts a repartition over the query block.
SELECT /*+ REPARTITION(2) */ store_id FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
SELECT /*+ COALESCE(1) */ store_id FROM hav_orders GROUP BY store_id HAVING count(*) > 0 SORT BY status, store_id;
(SELECT /*+ REPARTITION_BY_RANGE(2, store_id) */ store_id FROM hav_orders GROUP BY store_id) ORDER BY status, store_id;
-- Valid: a qualified variable, a selected column under SELECT DISTINCT, and DISTRIBUTE BY, also
-- at the end of a parenthesized query before an ORDER BY, and a pipe ORDER BY, which resolve the
-- name to the variable.
SELECT store_id FROM hav_orders GROUP BY store_id HAVING session.status = 'open' ORDER BY store_id;
SELECT store_id FROM hav_orders GROUP BY store_id ORDER BY system.session.status, store_id;
SELECT DISTINCT store_id FROM hav_orders GROUP BY store_id ORDER BY store_id;
SELECT store_id FROM hav_orders GROUP BY store_id DISTRIBUTE BY status;
(SELECT store_id FROM hav_orders GROUP BY store_id DISTRIBUTE BY store_id) ORDER BY status, store_id;
SELECT store_id FROM hav_orders GROUP BY store_id |> ORDER BY status, store_id;

-- The legacy behavior resolves these names to the outer column, function parameter or variable.
SET spark.sql.legacy.resolveUngroupedColumnAsOuterReferenceOrVariable=true;
SELECT s.store_id FROM hav_stores s WHERE s.store_id IN (SELECT store_id FROM hav_orders GROUP BY store_id HAVING status = 'open');
SELECT store_id FROM hav_orders GROUP BY store_id HAVING status = 'open';
SELECT store_id FROM hav_orders GROUP BY store_id HAVING count(*) > 0 ORDER BY status, store_id;
SELECT DISTINCT store_id FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
SELECT DISTINCT store_id FROM hav_orders GROUP BY store_id ORDER BY (SELECT max(u.v) FROM VALUES (1) AS u(v) WHERE status = 'open'), store_id;
SELECT /*+ REPARTITION(2) */ store_id FROM hav_orders GROUP BY store_id ORDER BY status, store_id;
SELECT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id HAVING status = 'open';
SELECT DISTINCT o.store_id FROM hav_orders o JOIN hav_shipments sh ON sh.order_id = o.order_id GROUP BY o.store_id ORDER BY status, o.store_id;
SELECT store_id AS s, s + 1 AS t FROM hav_orders GROUP BY store_id ORDER BY status, 1;
CREATE OR REPLACE TEMPORARY FUNCTION hav_open_sum(status STRING) RETURNS BIGINT
RETURN (SELECT sum(store_id) FROM hav_orders HAVING status = 'open');
SELECT hav_open_sum('open'), hav_open_sum('closed');
RESET spark.sql.legacy.resolveUngroupedColumnAsOuterReferenceOrVariable;

DROP TEMPORARY VARIABLE status;
DROP TEMPORARY VARIABLE colname;
DROP TEMPORARY FUNCTION hav_open_sum;
DROP TEMPORARY FUNCTION hav_open_sum_qualified;
DROP TEMPORARY FUNCTION hav_plus_one;
DROP VIEW hav_stores;
DROP VIEW hav_orders;
DROP VIEW hav_shipments;

-- The following cases test the fixed-point analyzer
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;

-- A name in HAVING or ORDER BY that is a column of the aggregate input, neither grouped nor
-- aggregated, and also a SELECT alias, an outer column or a session variable of a different type
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING v >= 2.5;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING abs(v) >= 2.5;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k HAVING abs(v + '0') >= 2.5;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k HAVING ifnull(v >= 2.5, false);
SELECT k, map(1, avg(v)) AS m
FROM VALUES (1, 2, map(1, 0)), (1, 3, map(1, 0)), (2, 4, map(1, 0)) AS t(k, v, m)
GROUP BY k HAVING m.`1` >= 2.5;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k HAVING max(v) >= 3 AND v >= 2.5;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY ROLLUP(k) HAVING v >= 2.5;
-- Over grouping sets also when the condition needs no type coercion: the field, element or key
-- is extracted from the alias, whose type differs from the column's
CREATE TEMPORARY VIEW hav_struct AS SELECT * FROM VALUES
  (1, 10, named_struct('a', 1, 'b', 2)),
  (1, 30, named_struct('a', 1, 'b', 2)),
  (2, 20, named_struct('a', 1, 'b', 2))
  AS hav_struct(k, x, s);
SELECT k, named_struct('b', min(x), 'a', max(x)) AS s FROM hav_struct
GROUP BY ROLLUP(k) HAVING s['a'] = 30;
SELECT k, named_struct('b', min(x), 'a', max(x)) AS s FROM hav_struct
GROUP BY GROUPING SETS ((k), ()) HAVING s['a'] = 30;
SELECT k, named_struct('b', min(x), 'a', max(x)) AS s FROM hav_struct
GROUP BY ROLLUP(k) HAVING s['a'] = (SELECT max(c) FROM VALUES (30) AS y(c));
SELECT k, map(0, avg(v)) AS m FROM VALUES (1, 2, array(5)), (1, 3, array(5)), (2, 4, array(5)) AS t(k, v, m)
GROUP BY ROLLUP(k) HAVING m[0] = 4;
-- A grouping column in such a condition is still the grouping column, also when the SELECT list
-- shadows or leaves it out
SELECT k + 10 AS k, max(x) AS x FROM hav_struct GROUP BY ROLLUP(k) HAVING k = 1 AND x = 30;
SELECT max(x) AS x FROM hav_struct GROUP BY ROLLUP(k) HAVING k > 0 AND x = 30;
-- Without grouping sets: a DATE column shadowed by a TIMESTAMP alias, an outer column, a session
-- variable in HAVING, in ORDER BY and in ORDER BY above HAVING, and a scalar and an IN subquery.
-- The outer-column and session-variable cases now fail with UNRESOLVED_COLUMN unless
-- spark.sql.legacy.resolveUngroupedColumnAsOuterReferenceOrVariable is set (see below)
SELECT k, max(ts) AS d
FROM VALUES (1, DATE'2024-01-01', TIMESTAMP'2024-01-01 10:00:00'),
            (2, DATE'2024-01-01', TIMESTAMP'2024-01-01 08:00:00') AS t(k, d, ts)
GROUP BY k HAVING d > '2024-01-01 09:00:00';
SELECT * FROM VALUES (2.5D) AS o(hav_thr) WHERE NOT EXISTS (
  SELECT k FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr) GROUP BY k HAVING count(*) >= hav_thr
);
DECLARE VARIABLE hav_thr DOUBLE DEFAULT 1.5;
SELECT k, count(*) FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k HAVING count(*) >= hav_thr;
SET VARIABLE hav_thr = 0.5;
SELECT k, count(*) FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k ORDER BY count(*) * hav_thr DESC, k;
SELECT k, count(*) FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k ORDER BY ifnull(count(*) * hav_thr, 0) DESC, k;
SELECT k, count(*) FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k HAVING count(*) > 0 ORDER BY count(*) * hav_thr DESC, k;
DROP TEMPORARY VARIABLE hav_thr;
SELECT k, CAST(k AS DOUBLE) / 2 AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k HAVING v >= (SELECT max(a) FROM VALUES (0.5), (0.75) AS s(a));
SELECT k, CAST(k AS DOUBLE) / 2 AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k HAVING v IN (SELECT a FROM VALUES (0.5), (1.5) AS s(a));
-- The name twice in one condition
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING v >= 2.5 AND v < 10;
SELECT k, CAST(k AS DOUBLE) / 2 AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k HAVING v >= 0.5 AND v < (SELECT max(a) FROM VALUES (10) AS s(a));
-- Fails as when the alias is named directly: `&` has no common type for DOUBLE and BIGINT
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING (v & 1L) = 0;

-- The same, when a grouping expression references the column. The single-pass analyzer resolves
-- the name to the column there and rejects these queries. The outer-column and session-variable
-- cases now fail with UNRESOLVED_COLUMN unless
-- spark.sql.legacy.resolveUngroupedColumnAsOuterReferenceOrVariable is set (see below).
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)
GROUP BY k, v > 0 HAVING v >= 2.5;
SELECT * FROM VALUES (2.5D) AS o(hav_thr) WHERE NOT EXISTS (
  SELECT k FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr)
  GROUP BY k, hav_thr > 0 HAVING count(*) >= hav_thr
);
DECLARE VARIABLE hav_thr DOUBLE DEFAULT 1.5;
SELECT k, count(*) FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k, hav_thr > 0 HAVING count(*) >= hav_thr;
DROP TEMPORARY VARIABLE hav_thr;

-- The legacy behavior keeps the type coercion and the extractions done for the column
SET spark.sql.legacy.keepInputColumnCoercionOnReResolution=true;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING v >= 2.5;
SELECT k, avg(v) AS v FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v) GROUP BY k HAVING (v & 1L) = 0;
SELECT k, named_struct('b', min(x), 'a', max(x)) AS s FROM hav_struct
GROUP BY ROLLUP(k) HAVING s['a'] = 30;
SELECT k, map(0, avg(v)) AS m FROM VALUES (1, 2, array(5)), (1, 3, array(5)), (2, 4, array(5)) AS t(k, v, m)
GROUP BY ROLLUP(k) HAVING m[0] = 4;
SET spark.sql.legacy.keepInputColumnCoercionOnReResolution=false;
DROP VIEW hav_struct;
RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;

-- With the legacy resolution of an ungrouped input column, a name that is also an outer column or a
-- session variable is re-resolved to it, and the type coercion is redone for its type
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;
SET spark.sql.legacy.resolveUngroupedColumnAsOuterReferenceOrVariable=true;
SELECT * FROM VALUES (2.5D) AS o(hav_thr) WHERE NOT EXISTS (
  SELECT k FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr) GROUP BY k HAVING count(*) >= hav_thr
);
SELECT * FROM VALUES (2.5D) AS o(hav_thr) WHERE NOT EXISTS (
  SELECT k FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr)
  GROUP BY k, hav_thr > 0 HAVING count(*) >= hav_thr
);
DECLARE VARIABLE hav_thr DOUBLE DEFAULT 1.5;
SELECT k, count(*) FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k HAVING count(*) >= hav_thr;
SELECT k, count(*) FROM VALUES (1, 0), (1, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k, hav_thr > 0 HAVING count(*) >= hav_thr;
SET VARIABLE hav_thr = 0.5;
SELECT k, count(*) FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k ORDER BY count(*) * hav_thr DESC, k;
SELECT k, count(*) FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k ORDER BY ifnull(count(*) * hav_thr, 0) DESC, k;
SELECT k, count(*) FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
GROUP BY k HAVING count(*) > 0 ORDER BY count(*) * hav_thr DESC, k;
DROP TEMPORARY VARIABLE hav_thr;
RESET spark.sql.legacy.resolveUngroupedColumnAsOuterReferenceOrVariable;
-- A WHERE or an ORDER BY directly on an unaliased PIVOT keeps resolving a pivot input column to a
-- same-named session variable, with the type coercion redone for the variable's type
DECLARE VARIABLE region DOUBLE DEFAULT 2020.5;
SELECT * FROM VALUES (2020, 1, 'a'), (2021, 1, 'b') AS t(year, region, name)
PIVOT (max(name) FOR region IN (1 AS r1)) WHERE CAST(year AS BIGINT) >= region;
SET VARIABLE region = 2020.6;
FROM VALUES (2020, 1, 'a'), (2021, 1, 'b') AS t(year, region, name)
PIVOT (max(name) FOR region IN (1 AS r1)) ORDER BY abs(CAST(year AS BIGINT) - region);
DROP TEMPORARY VARIABLE region;
RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;
