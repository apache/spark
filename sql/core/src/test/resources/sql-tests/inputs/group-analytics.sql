CREATE OR REPLACE TEMPORARY VIEW testData AS SELECT * FROM VALUES
(1, 1), (1, 2), (2, 1), (2, 2), (3, 1), (3, 2)
AS testData(a, b);

-- CUBE on overlapping columns
SELECT a + b, b, SUM(a - b) FROM testData GROUP BY a + b, b WITH CUBE;

SELECT a, b, SUM(b) FROM testData GROUP BY a, b WITH CUBE;

-- ROLLUP on overlapping columns
SELECT a + b, b, SUM(a - b) FROM testData GROUP BY a + b, b WITH ROLLUP;

SELECT a, b, SUM(b) FROM testData GROUP BY a, b WITH ROLLUP;

CREATE OR REPLACE TEMPORARY VIEW courseSales AS SELECT * FROM VALUES
("dotNET", 2012, 10000), ("Java", 2012, 20000), ("dotNET", 2012, 5000), ("dotNET", 2013, 48000), ("Java", 2013, 30000)
AS courseSales(course, year, earnings);

-- ROLLUP
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY ROLLUP(course, year) ORDER BY course, year;
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY ROLLUP(course, year, (course, year)) ORDER BY course, year;
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY ROLLUP(course, year, (course, year), ()) ORDER BY course, year;

-- CUBE
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY CUBE(course, year) ORDER BY course, year;
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY CUBE(course, year, (course, year)) ORDER BY course, year;
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY CUBE(course, year, (course, year), ()) ORDER BY course, year;

-- GROUPING SETS
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY course, year GROUPING SETS(course, year);
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY course, year GROUPING SETS(course, year, ());
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY course, year GROUPING SETS(course);
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY course, year GROUPING SETS(year);

-- Partial ROLLUP/CUBE/GROUPING SETS
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY course, CUBE(course, year) ORDER BY course, year;
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY CUBE(course, year), ROLLUP(course, year) ORDER BY course, year;
SELECT course, year, SUM(earnings) FROM courseSales GROUP BY CUBE(course, year), ROLLUP(course, year), GROUPING SETS(course, year) ORDER BY course, year;

-- GROUPING SETS with aggregate functions containing groupBy columns
SELECT course, SUM(earnings) AS sum FROM courseSales
GROUP BY course, earnings GROUPING SETS((), (course), (course, earnings)) ORDER BY course, sum;
SELECT course, SUM(earnings) AS sum, GROUPING_ID(course, earnings) FROM courseSales
GROUP BY course, earnings GROUPING SETS((), (course), (course, earnings)) ORDER BY course, sum;

-- GROUPING/GROUPING_ID
SELECT course, year, GROUPING(course), GROUPING(year), GROUPING_ID(course, year) FROM courseSales
GROUP BY CUBE(course, year);
SELECT course, year, GROUPING(course) FROM courseSales GROUP BY course, year;
SELECT course, year, GROUPING_ID(course, year) FROM courseSales GROUP BY course, year;
SELECT course, year, grouping__id FROM courseSales GROUP BY CUBE(course, year) ORDER BY grouping__id, course, year;

-- GROUPING/GROUPING_ID in having clause
SELECT course, year FROM courseSales GROUP BY CUBE(course, year)
HAVING GROUPING(year) = 1 AND GROUPING_ID(course, year) > 0 ORDER BY course, year;
SELECT course, year FROM courseSales GROUP BY course, year HAVING GROUPING(course) > 0;
SELECT course, year FROM courseSales GROUP BY course, year HAVING GROUPING_ID(course) > 0;
SELECT course, year FROM courseSales GROUP BY CUBE(course, year) HAVING grouping__id > 0;

-- GROUPING/GROUPING_ID in orderBy clause
SELECT course, year, GROUPING(course), GROUPING(year) FROM courseSales GROUP BY CUBE(course, year)
ORDER BY GROUPING(course), GROUPING(year), course, year;
SELECT course, year, GROUPING_ID(course, year) FROM courseSales GROUP BY CUBE(course, year)
ORDER BY GROUPING(course), GROUPING(year), course, year;
SELECT course, year FROM courseSales GROUP BY course, year ORDER BY GROUPING(course);
SELECT course, year FROM courseSales GROUP BY course, year ORDER BY GROUPING_ID(course);
SELECT course, year FROM courseSales GROUP BY CUBE(course, year) ORDER BY grouping__id, course, year;

-- Aliases in SELECT could be used in ROLLUP/CUBE/GROUPING SETS
SELECT a + b AS k1, b AS k2, SUM(a - b) FROM testData GROUP BY CUBE(k1, k2);
SELECT a + b AS k, b, SUM(a - b) FROM testData GROUP BY ROLLUP(k, b);
SELECT a + b, b AS k, SUM(a - b) FROM testData GROUP BY a + b, k GROUPING SETS(k);

-- GROUP BY use mixed Separate columns and CUBE/ROLLUP/Gr
SELECT a, b, count(1) FROM testData GROUP BY a, b, CUBE(a, b);
SELECT a, b, count(1) FROM testData GROUP BY a, b, ROLLUP(a, b);
SELECT a, b, count(1) FROM testData GROUP BY CUBE(a, b), ROLLUP(a, b);
SELECT a, b, count(1) FROM testData GROUP BY a, CUBE(a, b), ROLLUP(b);
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS((a, b), (a), ());
SELECT a, b, count(1) FROM testData GROUP BY a, CUBE(a, b), GROUPING SETS((a, b), (a), ());
SELECT a, b, count(1) FROM testData GROUP BY a, CUBE(a, b), ROLLUP(a, b), GROUPING SETS((a, b), (a), ());

-- Support nested CUBE/ROLLUP/GROUPING SETS in GROUPING SETS
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS(ROLLUP(a, b));
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS(GROUPING SETS((a, b), (a), ()));

SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS((a, b), GROUPING SETS(ROLLUP(a, b)));
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS((a, b, a, b), (a, b, a), (a, b));
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS(GROUPING SETS((a, b, a, b), (a, b, a), (a, b)));

SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS(ROLLUP(a, b), CUBE(a, b));
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS(GROUPING SETS((a, b), (a), ()), GROUPING SETS((a, b), (a), (b), ()));
SELECT a, b, count(1) FROM testData GROUP BY a, GROUPING SETS((a, b), (a), (), (a, b), (a), (b), ());

-- Additional grouping analytics coverage focused on combinations not exercised above:
-- aggregate functions in HAVING / ORDER BY over grouping analytics, lateral column
-- aliases over grouping functions, struct field access inside aggregates, uncorrelated
-- subqueries combined with grouping analytics, and negative cases.

CREATE TEMPORARY VIEW gidSrc AS SELECT * FROM VALUES
  (1, 10), (2, 20), (1, 30)
  AS gidSrc(col1, col2);

CREATE TEMPORARY VIEW aggSrc AS SELECT * FROM VALUES
  (1, 10), (2, 20), (1, 30), (2, 40)
  AS aggSrc(a, b);

CREATE TEMPORARY VIEW pairAb AS SELECT * FROM VALUES
  (1, 10), (2, 20)
  AS pairAb(a, b);

CREATE TEMPORARY VIEW qualSrc AS SELECT * FROM VALUES
  (1, 2)
  AS qualSrc(c1, c2);

CREATE TEMPORARY VIEW triStr AS SELECT * FROM VALUES
  (1, 'a', 10), (1, 'b', 20), (2, 'a', 30)
  AS triStr(col1, col2, col3);

CREATE TEMPORARY VIEW subOuter3 AS SELECT * FROM VALUES
  (1, 10), (1, 20), (2, 30)
  AS subOuter3(col1, col2);

CREATE TEMPORARY VIEW subOuter4 AS SELECT * FROM VALUES
  (1, 10), (1, 20), (2, 30), (3, 40)
  AS subOuter4(col1, col2);

CREATE TEMPORARY VIEW notInOuter AS SELECT * FROM VALUES
  (1, 10), (2, 20), (3, 30)
  AS notInOuter(col1, col2);

CREATE TEMPORARY VIEW exprOuter AS SELECT * FROM VALUES
  (1, 10, 100), (1, 10, 200), (2, 30, 300)
  AS exprOuter(col1, col2, col3);

CREATE TEMPORARY VIEW cubeStr AS SELECT * FROM VALUES
  (1, 'a', 10), (2, 'b', 20)
  AS cubeStr(col1, col2, col3);

CREATE TEMPORARY VIEW localOuter AS SELECT * FROM VALUES (10), (20) AS localOuter(col2);

CREATE TEMPORARY VIEW sub12 AS SELECT * FROM VALUES (1), (2) AS sub12(x);

CREATE TEMPORARY VIEW sub13 AS SELECT * FROM VALUES (1), (3) AS sub13(x);

CREATE TEMPORARY VIEW sub1132 AS SELECT * FROM VALUES (11), (32) AS sub1132(x);

CREATE TEMPORARY VIEW one3 AS SELECT * FROM VALUES (3) AS one3(x);

CREATE TEMPORARY VIEW maxW AS SELECT * FROM VALUES (10), (20) AS maxW(y);

CREATE TEMPORARY VIEW zeroDummy AS SELECT * FROM VALUES (0) AS zeroDummy(dummy);

CREATE TEMPORARY VIEW nums3 AS SELECT * FROM VALUES (1), (2), (3) AS nums3(x);

CREATE TEMPORARY VIEW wide34 AS SELECT * FROM VALUES
  (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34)
  AS wide34(c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11,c12,c13,c14,c15,c16,c17,c18,c19,c20,
            c21,c22,c23,c24,c25,c26,c27,c28,c29,c30,c31,c32,c33,c34);

CREATE TEMPORARY VIEW structThree AS SELECT * FROM VALUES
  ('a', 'b', named_struct('val', CAST(1 AS BIGINT)), named_struct('val', 1.0), named_struct('val', 2.0))
  AS structThree(col1, col2, s1, s2, s3);

CREATE TEMPORARY VIEW structOne AS SELECT * FROM VALUES
  ('a', 'b', named_struct('val', CAST(1 AS BIGINT)))
  AS structOne(col1, col2, s1);

CREATE TEMPORARY VIEW structNested AS SELECT * FROM VALUES
  ('a', named_struct('inner', named_struct('val', CAST(1 AS BIGINT))))
  AS structNested(col1, s1);


-- No-argument grouping_id() function (distinct from GROUPING_ID(col, ...) and grouping__id)
SELECT col1, grouping_id()
FROM gidSrc
GROUP BY col1 WITH ROLLUP
ORDER BY col1;

SELECT col1, col2, grouping_id()
FROM gidSrc
GROUP BY GROUPING SETS ((col1, col2), (col1), ())
ORDER BY col1, col2;


-- Lateral column aliases that reference grouping() / grouping_id() results
SELECT col1, grouping_id() AS gid, gid + 1 AS gid_plus
FROM gidSrc
GROUP BY col1 WITH ROLLUP
ORDER BY col1;

SELECT col1, grouping(col1) AS g, g + 1 AS g_plus
FROM gidSrc
GROUP BY col1 WITH ROLLUP
ORDER BY col1;

SELECT col1, grouping_id() AS gid, CASE WHEN gid = 0 THEN 'detail' ELSE 'total' END AS level
FROM gidSrc
GROUP BY col1 WITH ROLLUP
ORDER BY col1;

SELECT grouping_id() AS gid, SUM(col2) AS s, gid + s AS combined
FROM gidSrc
GROUP BY col1 WITH ROLLUP
ORDER BY col1;


-- Wide (34-column) grouping set
SELECT count(*)
FROM wide34
GROUP BY GROUPING SETS ((c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11,c12,c13,c14,c15,c16,c17,
                         c18,c19,c20,c21,c22,c23,c24,c25,c26,c27,c28,c29,c30,c31,c32,c33,c34));


-- Ordinal references inside ROLLUP / GROUPING SETS
SELECT col1, col2, SUM(col3)
FROM triStr
GROUP BY ROLLUP(1, 2)
ORDER BY col1 NULLS LAST, col2 NULLS LAST;

SELECT a, b, count(1)
FROM pairAb
GROUP BY GROUPING SETS ((1, a), (b))
ORDER BY a, b;


-- Aggregate functions in HAVING over grouping analytics (filtering rolled-up groups)
SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY GROUPING SETS ((a, b), (a))
HAVING SUM(b) > 15
ORDER BY a, b;

SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY CUBE(a, b)
HAVING SUM(b) > 15
ORDER BY a, b;

SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY ROLLUP(a, b)
HAVING SUM(b) > 15
ORDER BY a, b;

SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY GROUPING SETS ((a, b), (a))
HAVING COUNT(b) > 1
ORDER BY a, b;

SELECT a + 1 AS ak, b, SUM(b) AS sb
FROM aggSrc
GROUP BY GROUPING SETS ((a + 1, b), (a + 1))
HAVING SUM(b) > 15
ORDER BY ak, b;

SELECT a, b, SUM(a + b) AS s
FROM aggSrc
GROUP BY GROUPING SETS ((a, b), (a))
HAVING SUM(a + b) > 20
ORDER BY a, b;

SELECT c1
FROM qualSrc
GROUP BY ROLLUP(qualSrc.c1)
HAVING qualSrc.c1 = 1;


-- Aggregate functions in ORDER BY over grouping analytics
SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY GROUPING SETS ((a, b), (a))
ORDER BY SUM(b);

SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY CUBE(a, b)
ORDER BY SUM(b);

SELECT a, b, SUM(b) AS sb
FROM aggSrc
GROUP BY ROLLUP(a, b)
ORDER BY SUM(b);


-- Struct field access inside aggregates over grouping analytics
SELECT col1, col2, SUM(s1.val) AS sum1, SUM(s2.val) AS sum2, SUM(s3.val) AS sum3
FROM structThree
GROUP BY GROUPING SETS ((col1, col2), ())
ORDER BY col1;

SELECT col1, col2, SUM(s1.val) AS sum1
FROM structOne
GROUP BY ROLLUP (col1, col2)
ORDER BY col1, col2;

SELECT col1, SUM(s1.inner.val) AS sum1
FROM structNested
GROUP BY GROUPING SETS ((col1), ())
ORDER BY col1;


-- Uncorrelated scalar subquery in the SELECT list, combined with grouping analytics
SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM nums3) AS const_cnt
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM nums3) AS const_cnt
FROM subOuter3
GROUP BY GROUPING SETS ((col1), ())
ORDER BY col1 NULLS LAST;

SELECT col1, col2, SUM(col3) AS s,
       (SELECT COUNT(*) FROM sub12) AS const_cnt
FROM cubeStr
GROUP BY CUBE(col1, col2)
ORDER BY col1 NULLS LAST, col2 NULLS LAST;

-- Multiple uncorrelated scalar subqueries with ROLLUP
SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM sub12) AS cnt,
       (SELECT MAX(y) FROM maxW) AS max_val
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Uncorrelated scalar subquery computing the same local expression as the ROLLUP grouping key
SELECT 1 + 1 AS gkey, SUM(col2) AS s,
       (SELECT 1 + 1 FROM zeroDummy) AS local_expr
FROM localOuter
GROUP BY ROLLUP(1 + 1)
ORDER BY gkey NULLS LAST;


-- Subquery in WHERE (pre-aggregation filter) with grouping analytics
SELECT col1, SUM(col2) AS s
FROM subOuter4
WHERE col1 IN (SELECT x FROM sub12)
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

SELECT col1, SUM(col2) AS s
FROM subOuter4
WHERE EXISTS (SELECT 1 FROM sub12 WHERE sub12.x = subOuter4.col1)
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

SELECT col1, SUM(col2) AS s
FROM notInOuter
WHERE col1 NOT IN (SELECT x FROM one3)
GROUP BY GROUPING SETS((col1), ())
ORDER BY col1 NULLS LAST;


-- Correlated subquery in the SELECT list whose predicate references a grouping key:
-- currently rejected when combined with ROLLUP (the correlated grouping key is treated
-- as a non-aggregating expression). Captured to lock down the current behavior.
SELECT col1, SUM(col2) AS s,
       EXISTS (SELECT 1 FROM sub12 WHERE sub12.x = col1) AS has_match
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Uncorrelated IN subquery in the SELECT list whose left side is a grouping key.
-- For the rolled-up grand-total row the grouping key is NULL.
SELECT col1, SUM(col2) AS s,
       col1 IN (SELECT x FROM sub13) AS in_result
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

SELECT col1 + col2 AS gkey, SUM(col3) AS s,
       (col1 + col2) IN (SELECT x FROM sub1132) AS in_result
FROM exprOuter
GROUP BY ROLLUP(col1 + col2)
ORDER BY gkey NULLS LAST;


-- Negative: grouping()/grouping_id() referencing a column that is not a grouping column
SELECT GROUPING(col2)
FROM gidSrc
GROUP BY ROLLUP(col1);

SELECT GROUPING_ID(col1, col2)
FROM gidSrc
GROUP BY ROLLUP(col1);

-- Negative: window function in GROUP BY
SELECT SUM(a)
FROM (SELECT 1 AS a) t
GROUP BY ROW_NUMBER() OVER (ORDER BY a);


-- DISTINCT aggregates, aggregate FILTER, and grouping-function-plus-aggregate
-- combinations over grouping analytics.

CREATE TEMPORARY VIEW distSrc AS SELECT * FROM VALUES
  (1, 10), (1, 10), (1, 20), (2, 30), (2, 30)
  AS distSrc(a, b);

-- DISTINCT aggregates over grouping analytics
SELECT a, COUNT(DISTINCT b) AS dcnt, SUM(DISTINCT b) AS dsum
FROM distSrc
GROUP BY ROLLUP(a)
ORDER BY a NULLS LAST;

SELECT a, COUNT(DISTINCT b) AS dcnt
FROM distSrc
GROUP BY CUBE(a)
ORDER BY a NULLS LAST;

-- DISTINCT aggregate in HAVING over grouping analytics
SELECT a, SUM(b) AS s
FROM distSrc
GROUP BY ROLLUP(a)
HAVING COUNT(DISTINCT b) > 1
ORDER BY a NULLS LAST;

-- Aggregate FILTER (WHERE ...) over grouping analytics (the FILTER predicate references
-- the original column, not the Expand-nullified grouping key)
SELECT a, b, SUM(b) FILTER (WHERE b > 15) AS sfilt
FROM aggSrc
GROUP BY CUBE(a, b)
ORDER BY a NULLS LAST, b NULLS LAST;

SELECT a, COUNT(*) FILTER (WHERE b > 15) AS cfilt
FROM aggSrc
GROUP BY ROLLUP(a)
ORDER BY a NULLS LAST;

-- Grouping function combined with an aggregate filter in HAVING
SELECT a, b, SUM(b) AS s
FROM aggSrc
GROUP BY CUBE(a, b)
HAVING GROUPING_ID(a, b) = 0 AND SUM(b) > 15
ORDER BY a, b;

SELECT a, SUM(b) AS s, GROUPING(a) AS ga
FROM aggSrc
GROUP BY ROLLUP(a)
HAVING SUM(b) > 30
ORDER BY a NULLS LAST;

-- GROUPING SETS with only the empty grouping set (grand total)
SELECT SUM(b) AS s
FROM aggSrc
GROUP BY GROUPING SETS (());


-- Multiple, nested, and otherwise complex subqueries combined with grouping analytics.

-- Nested scalar subquery (subquery inside a subquery) in the SELECT list
SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM nums3 WHERE x < (SELECT MAX(y) FROM maxW)) AS nested_cnt
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Scalar subquery whose inner query itself uses grouping analytics
SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM (SELECT a FROM aggSrc GROUP BY CUBE(a))) AS cube_rows
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Scalar subquery with its own GROUP BY inside, in the SELECT list
SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM (SELECT a FROM aggSrc GROUP BY a)) AS distinct_a
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- IN subquery in WHERE whose inner query uses grouping analytics
SELECT col1, col2, COUNT(*) AS cnt
FROM cubeStr
WHERE col1 IN (SELECT a FROM aggSrc GROUP BY ROLLUP(a) HAVING a IS NOT NULL)
GROUP BY CUBE(col1, col2)
ORDER BY col1 NULLS LAST, col2 NULLS LAST;

-- Nested IN subquery (IN inside IN) in WHERE
SELECT col1, SUM(col2) AS s
FROM subOuter4
WHERE col1 IN (SELECT x FROM sub13 WHERE x IN (SELECT a FROM aggSrc))
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Correlated EXISTS (pre-aggregation, on a base column) with a nested IN inside
SELECT col1, SUM(col2) AS s
FROM subOuter4
WHERE EXISTS (
  SELECT 1 FROM sub12
  WHERE sub12.x = subOuter4.col1 AND sub12.x IN (SELECT a FROM aggSrc)
)
GROUP BY GROUPING SETS((col1), ())
ORDER BY col1 NULLS LAST;

-- Uncorrelated scalar subquery in HAVING
SELECT a, SUM(b) AS s
FROM aggSrc
GROUP BY ROLLUP(a)
HAVING SUM(b) > (SELECT AVG(y) FROM maxW)
ORDER BY a NULLS LAST;

-- Two uncorrelated scalar subqueries combined in HAVING
SELECT a, SUM(b) AS s
FROM aggSrc
GROUP BY ROLLUP(a)
HAVING SUM(b) > (SELECT MIN(y) FROM maxW) AND COUNT(*) >= (SELECT COUNT(*) FROM sub12) - 2
ORDER BY a NULLS LAST;

-- Scalar subquery used inside an ORDER BY expression
SELECT a, SUM(b) AS s
FROM aggSrc
GROUP BY CUBE(a)
ORDER BY SUM(b) + (SELECT MAX(y) FROM maxW), a NULLS LAST;

-- Scalar subquery value combined arithmetically with an aggregate
SELECT a, b, SUM(b) + (SELECT MAX(y) FROM maxW) AS s_plus
FROM aggSrc
GROUP BY CUBE(a, b)
ORDER BY a NULLS LAST, b NULLS LAST;

-- Subqueries in three different clauses (SELECT, WHERE, HAVING) at once
SELECT col1, SUM(col2) AS s,
       (SELECT COUNT(*) FROM nums3) AS n
FROM subOuter4
WHERE col1 IN (SELECT x FROM sub12)
GROUP BY ROLLUP(col1)
HAVING SUM(col2) > (SELECT MIN(y) FROM maxW)
ORDER BY col1 NULLS LAST;

-- IN subquery in WHERE plus an uncorrelated scalar subquery in the SELECT list
SELECT col1, col2, COUNT(*) AS cnt, (SELECT SUM(y) FROM maxW) AS total
FROM cubeStr
WHERE col1 IN (SELECT a FROM aggSrc)
GROUP BY CUBE(col1, col2)
ORDER BY col1 NULLS LAST, col2 NULLS LAST;

-- NOT IN over a filtered subquery, with GROUPING SETS
SELECT col1, SUM(col2) AS s
FROM subOuter4
WHERE col1 NOT IN (SELECT x FROM sub12 WHERE x > 1)
GROUP BY GROUPING SETS((col1), ())
ORDER BY col1 NULLS LAST;

-- Uncorrelated IN in the SELECT list where the subquery aggregates
SELECT col1, SUM(col2) AS s,
       col1 IN (SELECT MAX(a) FROM aggSrc) AS is_max_a
FROM subOuter3
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Correlated scalar subquery in WHERE (pre-aggregation, on a base column)
SELECT col1, SUM(col2) AS s
FROM subOuter4
WHERE col2 > (SELECT AVG(x) FROM sub12 WHERE x <= subOuter4.col1)
GROUP BY ROLLUP(col1)
ORDER BY col1 NULLS LAST;

-- Visible struct field as a ROLLUP, CUBE and GROUPING SETS grouping key
SELECT payload.file_name
FROM VALUES
  (named_struct('file_name', 'a')),
  (named_struct('file_name', 'b'))
AS t(payload)
GROUP BY ROLLUP(payload.file_name);

SELECT payload.file_name
FROM VALUES
  (named_struct('file_name', 'a')),
  (named_struct('file_name', 'b'))
AS t(payload)
GROUP BY CUBE(payload.file_name);

SELECT payload.file_name
FROM VALUES
  (named_struct('file_name', 'a')),
  (named_struct('file_name', 'b'))
AS t(payload)
GROUP BY GROUPING SETS ((payload.file_name), ());

-- A nested struct field, struct fields next to each other, and GROUPING() of a struct field.
SELECT payload.meta.name, count(*) AS cnt
FROM VALUES
  (named_struct('meta', named_struct('name', 'a'))),
  (named_struct('meta', named_struct('name', 'b')))
AS t(payload)
GROUP BY ROLLUP(payload.meta.name);

SELECT payload.file_name, payload.size, sum(payload.size) AS total,
  GROUPING(payload.file_name) AS g
FROM VALUES
  (named_struct('file_name', 'a', 'size', 1)),
  (named_struct('file_name', 'a', 'size', 2)),
  (named_struct('file_name', 'b', 'size', 3))
AS t(payload)
GROUP BY ROLLUP(payload.file_name, payload.size);

-- A struct field grouping key referenced by HAVING and through a SELECT alias.
SELECT payload.file_name
FROM VALUES
  (named_struct('file_name', 'a')),
  (named_struct('file_name', 'b'))
AS t(payload)
GROUP BY ROLLUP(payload.file_name)
HAVING payload.file_name IS NOT NULL;

SELECT payload.file_name AS fn
FROM VALUES
  (named_struct('file_name', 'a')),
  (named_struct('file_name', 'b'))
AS t(payload)
GROUP BY ROLLUP(fn);


-- HAVING is evaluated before the window functions in the SELECT list, so the windows only see
-- the groups that HAVING keeps.

CREATE TEMPORARY VIEW regionSales AS SELECT * FROM VALUES
  ('east', 'q1', 100), ('east', 'q2', 50),
  ('west', 'q1', 80), ('west', 'q2', 40),
  ('north', 'q1', 60),
  ('south', 'q1', 30), ('south', 'q2', 10)
  AS regionSales(region, quarter, amount);

-- HAVING on a grouping column with ROLLUP
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY rnk;

-- HAVING on a SELECT alias with CUBE
SELECT region, MAX(amount) AS max_amount,
       RANK() OVER (ORDER BY MAX(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY CUBE(region)
HAVING max_amount < 100
ORDER BY rnk;

-- HAVING on a grouping column with GROUPING SETS
SELECT region, quarter, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS ((region), (quarter))
HAVING region IS NOT NULL
ORDER BY rnk;

-- HAVING on an aggregate function that is not in the SELECT list
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING COUNT(*) > 1L
ORDER BY rnk;

-- Several window specifications, partitioned by a grouping column and over an aggregate
SELECT region, quarter, SUM(amount) AS revenue,
       RANK() OVER (PARTITION BY region ORDER BY SUM(amount) DESC) AS rnk_in_region,
       COUNT(*) OVER (PARTITION BY region) AS cnt_in_region,
       SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region, quarter)
HAVING quarter IS NOT NULL
ORDER BY region, quarter;

-- QUALIFY filters on the window results, which only see the groups that HAVING keeps
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
QUALIFY rnk <= 2
ORDER BY rnk;

-- HAVING with an IN subquery
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IN (SELECT region FROM regionSales WHERE amount >= 60)
ORDER BY rnk;

-- LAG does not see the grand total that HAVING removes
SELECT region, SUM(amount) AS revenue,
       LAG(SUM(amount)) OVER (ORDER BY region) AS prev_revenue
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY region;

-- HAVING on GROUPING_ID()
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING_ID() = 0L
ORDER BY rnk;

-- SELECT DISTINCT over a window function
SELECT DISTINCT COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY cnt;

-- HAVING cannot reference the alias of a window function, as with a plain GROUP BY
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING rnk <= 2;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING rnk <= 2;

-- The error proposes a SELECT alias named `_w0`, but not the column with that name generated to
-- compute the window functions, ...
SELECT region, SUM(amount) AS _w0,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING rnk <= 2;

-- ... and proposes no column if HAVING can see only generated columns
SELECT SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING nosuch > 1;

-- The same for the column generated for an aggregate function that is an operand next to a window
-- function, here `_w0` for the first SUM(amount): HAVING cannot reference it by its name, and the
-- error does not propose it
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100;

SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share
FROM regionSales
GROUP BY ROLLUP(region)
HAVING nosuch > 1;

SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share
FROM regionSales
GROUP BY region
HAVING _w0 > 100;

SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share
FROM regionSales
GROUP BY region
HAVING nosuch > 1;

-- To filter on the value of such a column, repeat its expression
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share
FROM regionSales
GROUP BY ROLLUP(region)
HAVING SUM(amount) > 100;

SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share
FROM regionSales
GROUP BY region
HAVING SUM(amount) > 100;

-- The alias of a window function fails the same way when the condition needs an implicit cast or
-- also has an aggregate function
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING rnk <= 2L
ORDER BY region;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING rnk <= 2 AND COUNT(*) > 1L
ORDER BY region;

-- The error names the column as HAVING spells it, at its position, as with a plain GROUP BY
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING RNK <= 2
ORDER BY region;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING RNK <= 2
ORDER BY region;

-- A name in HAVING does not resolve to a column generated to compute the window functions, which
-- keeps its name, here `_w0`: it resolves to the column with that name, or fails if only a window
-- function has that alias
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS _w0
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 <= 2
ORDER BY region;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS _w0
FROM regionSales
GROUP BY region
HAVING _w0 <= 2
ORDER BY region;

SELECT region, SUM(amount) AS _w0,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100
ORDER BY region;

SELECT region, SUM(amount) AS _w0,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING _w0 > 100
ORDER BY region;

-- The same when HAVING names the SELECT aliases `_w0` and `_w0_1`, and when a grouping column in
-- the SELECT list is named `_w0`
SELECT region, SUM(amount) AS _w0, MAX(amount) AS _w0_1,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING _w0 > 100 AND _w0_1 > 50
ORDER BY region;

SELECT _w0, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY ROLLUP(_w0)
HAVING _w0 IS NOT NULL
ORDER BY _w0;

SELECT _w0, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY _w0
HAVING _w0 IS NOT NULL
ORDER BY _w0;

-- The same when a function in HAVING delays the resolution of the condition until the window
-- functions are extracted
SELECT _w0, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY ROLLUP(_w0)
HAVING upper(_w0) IS NOT NULL
ORDER BY rnk;

-- With two window functions, HAVING cannot reference a generated column by its name in another
-- case, or by the name of the second generated column
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _W0 > 100;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w1 > 100;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn
FROM regionSales
GROUP BY region
HAVING _W0 > 100;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn
FROM regionSales
GROUP BY region
HAVING _w1 > 100;

-- The same for a name in a subquery of the HAVING condition
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS _w0
FROM regionSales
GROUP BY region
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount > _w0)
ORDER BY region;

SELECT region, SUM(amount) AS _w0,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount > _w0)
ORDER BY region;

-- The same for a name that an IDENTIFIER clause builds, possibly only after the window functions
-- are extracted: from a literal, ...
SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER('_w0') > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING IDENTIFIER('_w0') > 100
ORDER BY region;

-- ... from a session variable or a function of one, ...
DECLARE OR REPLACE VARIABLE colName STRING DEFAULT '_w0';

DECLARE OR REPLACE VARIABLE colPrefix STRING DEFAULT '_w';

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER(colName) > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING IDENTIFIER(colName) > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER(concat(colPrefix, '0')) > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING IDENTIFIER(concat(colPrefix, '0')) > 100
ORDER BY region;

DROP TEMPORARY VARIABLE colName;

DROP TEMPORARY VARIABLE colPrefix;

-- ... from a parameter marker, ...
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;

EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY ROLLUP(region) HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;

-- ... also when the analyzer binds the parameter marker ...
SET spark.sql.legacy.parameterSubstitution.constantsOnly=true;

EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;

EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY ROLLUP(region) HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;

-- ... in a subquery of the HAVING condition, also in the arguments of a table function there
-- whose name the parameter marker gives ...
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount < IDENTIFIER(:c))
  ORDER BY region' USING '_w0' AS c;

EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING EXISTS (SELECT 1 FROM IDENTIFIER(:f)(array(_w0)) AS t(v) WHERE v > 100)
  ORDER BY region' USING 'explode' AS f;

-- ... while a parameter marker without a value fails as without window functions, also when the
-- query binds a value to another parameter marker ...
SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER(:c) > 100;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING IDENTIFIER(:c) > 100;

EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100' USING '_w0' AS d;

EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY ROLLUP(region) HAVING IDENTIFIER(:c) > 100' USING '_w0' AS d;

SELECT * FROM VALUES (1) AS o(x)
WHERE EXISTS (SELECT region, SUM(SUM(amount)) OVER () AS total
              FROM regionSales
              GROUP BY region
              HAVING IDENTIFIER(:c) > 100);

SELECT region, SUM(amount) AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER(:c) > 100;

RESET spark.sql.legacy.parameterSubstitution.constantsOnly;

-- ... and in a subquery of the HAVING condition
SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount < IDENTIFIER('_w0'))
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount < IDENTIFIER('_w0'))
ORDER BY region;

-- The same for a name in the arguments of a table function in a subquery whose name is an
-- IDENTIFIER clause, which hides them until the clause is evaluated, while a grouping column still
-- resolves there
SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING EXISTS (SELECT 1 FROM IDENTIFIER('explode')(array(_w0)) AS t(v) WHERE v > 100)
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING EXISTS (SELECT 1 FROM IDENTIFIER('explode')(array(region)) AS t(v) WHERE v = 'east')
ORDER BY region;

-- An IDENTIFIER clause still resolves to a SELECT alias or a grouping column of its name, also to
-- a SELECT alias named `_w0`
SELECT region, SUM(amount) AS revenue, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER('revenue') > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING IDENTIFIER('region') IS NOT NULL
ORDER BY region;

SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING IDENTIFIER('_w0') > 100
ORDER BY region;

-- The same for a name that an IDENTIFIER clause builds from an argument that the analyzer
-- evaluates only after the window functions are extracted: an argument with an optional reference
-- that names no column or variable, ...
SET spark.sql.optionalReferences.enabled=true;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER(coalesce(nosuch?, '_w0')) > 100
ORDER BY region;

-- ... or an optional reference to a variable ...
DECLARE OR REPLACE VARIABLE v STRING DEFAULT '_w0';

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER(coalesce(v?, 'x')) > 100
ORDER BY region;

DROP TEMPORARY VARIABLE v;

RESET spark.sql.optionalReferences.enabled;

-- ... or, under spark.sql.legacy.parameterSubstitution.constantsOnly, a parameter marker in a
-- HAVING inside a scalar subquery in the SELECT list, ...
SET spark.sql.legacy.parameterSubstitution.constantsOnly=true;

EXECUTE IMMEDIATE 'SELECT (SELECT COUNT(*) FROM (SELECT region, SUM(SUM(amount)) OVER () AS total
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)) AS n' USING '_w0' AS c;

-- ... inside an EXISTS subquery in the WHERE clause, ...
EXECUTE IMMEDIATE 'SELECT * FROM VALUES (1) AS o(x) WHERE EXISTS (SELECT region,
  SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)'
  USING '_w0' AS c;

-- ... inside an IN subquery in the WHERE clause, ...
EXECUTE IMMEDIATE 'SELECT * FROM VALUES (1) AS o(x) WHERE x IN (SELECT COUNT(*) - 1 FROM
  (SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
  HAVING IDENTIFIER(:c) > 100))' USING '_w0' AS c;

-- ... in a derived table of the query, ...
EXECUTE IMMEDIATE 'SELECT COUNT(*) AS n FROM (SELECT region, SUM(SUM(amount)) OVER () AS total
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)' USING '_w0' AS c;

-- ... in a subquery of the HAVING condition of a query with window functions, ...
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING EXISTS (SELECT 1 FROM (SELECT region, SUM(SUM(amount)) OVER () AS t2
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)) ORDER BY region'
  USING '_w0' AS c;

-- ... or in a CTE of the query
EXECUTE IMMEDIATE 'WITH w AS (SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100) SELECT COUNT(*) AS n FROM w' USING '_w0' AS c;

RESET spark.sql.legacy.parameterSubstitution.constantsOnly;

-- A name in a lambda function, which possibly becomes a column only after the window functions are
-- extracted, cannot resolve to a generated column either
SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING exists(array(100), x -> x < _w0)
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING exists(array(100), x -> x < _w0)
ORDER BY region;

-- Nor can a name that is resolved again together with a column that HAVING can only use as a
-- SELECT alias, here `amount`: a SELECT alias named `_w0` resolves to that alias, and a session
-- variable named `_w0` to its value
SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100L AND amount > 50
ORDER BY region;

SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100 AND amount > 50
ORDER BY region;

DECLARE OR REPLACE VARIABLE _w0 INT DEFAULT 1;

SELECT region, SUM(amount) AS revenue, MAX(amount) AS amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 = 1 AND amount > 50
ORDER BY region;

DROP TEMPORARY VARIABLE _w0;

-- Nor does a name in the ORDER BY or QUALIFY clause of such a query resolve to a generated column:
-- `_w0` resolves to the grouping column of that name, which the SELECT list does not have, so the
-- rows are sorted by region and QUALIFY keeps the group of length 4, ...
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY _w0
HAVING MAX(amount) > 0
ORDER BY _w0;

SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY ROLLUP(_w0)
HAVING _w0 IS NOT NULL
ORDER BY _w0;

SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT length(region) AS _w0, amount FROM regionSales)
GROUP BY _w0
HAVING MAX(amount) > 0
QUALIFY _w0 = 4;

SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT length(region) AS _w0, amount FROM regionSales)
GROUP BY ROLLUP(_w0)
HAVING _w0 IS NOT NULL
QUALIFY _w0 = 4;

-- ... and fails if no column has that name
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
ORDER BY _w0;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY _w0;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
QUALIFY _w0 > 100;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
QUALIFY _w0 > 100;

-- The same for SORT BY, DISTRIBUTE BY and CLUSTER BY
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
SORT BY _w0;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
DISTRIBUTE BY _w0;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
CLUSTER BY _w0;

-- To sort on the value of such a column, add its expression to the SELECT list with an alias
SELECT region, MAX(amount) AS m, SUM(amount) AS s, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
ORDER BY s;

-- QUALIFY resolves the name to a SELECT alias of that name, which was ambiguous with the generated
-- column
SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
QUALIFY _w0 > 100;

SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
QUALIFY _w0 > 100;

-- Without a HAVING clause, the generated columns stay in the name lookup: ORDER BY `_w0` sorts
-- by the generated SUM(amount), and QUALIFY `_w0` fails, also next to a SELECT alias of that
-- name
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY _w0
ORDER BY _w0;

SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT length(region) AS _w0, amount FROM regionSales)
GROUP BY _w0
QUALIFY _w0 = 4;

SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
QUALIFY _w0 > 100;

-- HAVING is evaluated before the window functions also under
-- spark.sql.legacy.keepInputColumnCoercionOnReResolution, under which a name in the condition that
-- is an input column and a SELECT alias, here `amount`, still resolves again to the alias, but
-- with the type coercion done for the input column: the window functions see only the groups that
-- HAVING keeps, the alias of a window function that is also an input column fails, and a SELECT
-- alias named `_w0` resolves to that alias, not to the generated column of that name for the
-- MIN(amount) that the window function orders by
SET spark.sql.legacy.keepInputColumnCoercionOnReResolution=true;

SELECT region, MAX(amount) AS amount, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING amount > 50
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS amount
FROM regionSales
GROUP BY ROLLUP(region)
HAVING amount > 100
ORDER BY region;

SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
       RANK() OVER (ORDER BY MIN(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100 AND amount > 50
ORDER BY region;

RESET spark.sql.legacy.keepInputColumnCoercionOnReResolution;

-- As with a plain GROUP BY, a name in HAVING that is the alias of a window function can still
-- resolve to a session variable
DECLARE OR REPLACE VARIABLE rnk INT DEFAULT 1;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING rnk <= 2
ORDER BY region;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING rnk <= 2
ORDER BY region;

DROP TEMPORARY VARIABLE rnk;

-- ... or to a local variable of a SQL script, here 1, so that HAVING keeps every group ...
--QUERY-DELIMITER-START
BEGIN
  DECLARE rnk INT DEFAULT 1;
  SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
  FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2 ORDER BY region;
END;
--QUERY-DELIMITER-END

-- ... or, in a subquery, to a column of the outer query: here o.rnk, so that HAVING keeps no group
-- when o.rnk is 3 and every group when o.rnk is 1
SELECT * FROM VALUES (3) AS o(rnk)
WHERE EXISTS (SELECT region, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
              FROM regionSales
              GROUP BY ROLLUP(region)
              HAVING rnk <= 2);

SELECT * FROM VALUES (1) AS o(rnk)
WHERE EXISTS (SELECT region, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
              FROM regionSales
              GROUP BY ROLLUP(region)
              HAVING rnk <= 2);

-- ... or to a function that can be called without parentheses, here current_date, which is never
-- NULL, so that HAVING keeps no group ...
SELECT region, LAG(SUM(amount)) OVER (ORDER BY region) AS current_date
FROM regionSales
GROUP BY ROLLUP(region)
HAVING current_date IS NULL
ORDER BY region;

-- ... as with a plain GROUP BY
SELECT region, LAG(SUM(amount)) OVER (ORDER BY region) AS current_date
FROM regionSales
GROUP BY region
HAVING current_date IS NULL
ORDER BY region;

-- A name that is the alias of a window function and an input column that is neither grouped nor
-- aggregated fails, as HAVING can use such a column only inside an aggregate function, also when
-- the condition has an aggregate function
SELECT region, SUM(SUM(amount)) OVER () AS amount
FROM regionSales
GROUP BY ROLLUP(region)
HAVING amount > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS amount
FROM regionSales
GROUP BY region
HAVING amount > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS amount
FROM regionSales
GROUP BY CUBE(region)
HAVING amount > 100 AND COUNT(*) > 1L
ORDER BY region;

-- A name that is the alias of a window function and a grouping column resolves to the grouping
-- column
SELECT region AS r, SUM(amount) AS s,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS region
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY r;

SELECT region AS r, SUM(amount) AS s,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS region
FROM regionSales
GROUP BY region
HAVING region IS NOT NULL
ORDER BY r;

-- A lateral column alias is not supported together with window functions and HAVING, as with a
-- plain GROUP BY
SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY rnk;

SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING region IS NOT NULL
ORDER BY rnk;

-- ... also when the window functions are partitioned by the column that HAVING filters on, for
-- which the legacy behavior returns the same rows as evaluating HAVING first
SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
       RANK() OVER (PARTITION BY region ORDER BY SUM(amount)) AS r
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY region;

-- A query whose SELECT list also has a generator function keeps the previous placement, as the
-- configuration doc says: HAVING is evaluated after the window functions, which also see the
-- group that HAVING removes, here the grand total, and it can reference the alias of a window
-- function
SELECT explode(array(region)) AS col, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING col IS NOT NULL;

SELECT explode(array(region)) AS col, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING cnt > 3;

-- grouping() and grouping_id() with arguments in HAVING, also when the condition needs an implicit
-- cast
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING(region) = 0
ORDER BY rnk;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING(region) = 1
ORDER BY rnk;

SELECT region, quarter, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY CUBE(region, quarter)
HAVING GROUPING_ID(region, quarter) = 1
ORDER BY rnk;

SELECT region, quarter, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY CUBE(region, quarter)
HAVING GROUPING_ID(region, quarter) = 2
ORDER BY rnk;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING(region) = 0 AND MAX(amount) > 50
ORDER BY rnk;

SELECT region, quarter, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS ((region), (quarter))
HAVING GROUPING(region) = 0
ORDER BY rnk;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING(region) = 0
ORDER BY GROUPING(region), rnk;

-- grouping() of a column that is not a grouping column is still an error
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING(quarter) = 0;

-- A correlated subquery in HAVING refers to the grouping column, not to the input column
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING NOT EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING region IN (SELECT s.region FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY CUBE(region)
HAVING EXISTS (SELECT 1 FROM VALUES ('east'), ('west') AS t(r) WHERE t.r = region)
ORDER BY region;

-- An outer reference inside an aggregate function keeps working
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = MAX(r.region))
ORDER BY region;

-- ... also next to an outer reference to the grouping column: MAX(r.region) still reads the input
-- column, so the grand total passes through the rows of west, the largest region of its input
SELECT region, SUM(amount) AS s, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s
               WHERE (s.region = r.region OR r.region IS NULL) AND s.region >= MAX(r.region))
ORDER BY region;

-- A correlated subquery in HAVING also refers to the grouping column when the SELECT list has the
-- grouping column only under an alias
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING NOT EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

-- ... as does the value of an uncorrelated IN subquery, and a correlated IN subquery
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING r.region IN (SELECT s.region FROM regionSales s WHERE s.amount > 50)
ORDER BY rg;

SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING 'q1' IN (SELECT s.quarter FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY CUBE(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

-- ... and a correlated scalar subquery, here over CUBE of two columns: only the groups of a region
-- and its first quarter pass
SELECT region AS rg, quarter, SUM(amount) AS s, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY CUBE(region, quarter)
HAVING quarter = (SELECT MIN(s.quarter) FROM regionSales s WHERE s.region = r.region)
ORDER BY rg, quarter;

-- ... also when the outer reference is qualified with the table name
SELECT region AS r, SUM(amount) AS s,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales t WHERE t.region = regionSales.region AND t.amount > 50)
ORDER BY r;

-- ... also for several grouping columns, with an outer aggregate function, in one subquery: only
-- the groups of a region and a quarter pass, each through its only row
SELECT region AS rg, quarter AS q, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY CUBE(region, quarter)
HAVING EXISTS (SELECT 1 FROM regionSales s
               WHERE s.region = r.region AND s.quarter = r.quarter AND s.amount >= MAX(r.amount))
ORDER BY rg, q;

-- ... and for two subqueries in the condition: only north has a row above 50 and no q2 row
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) AND
  NOT EXISTS (SELECT 1 FROM regionSales t WHERE t.region = r.region AND t.quarter = 'q2')
ORDER BY rg;

-- An outer reference of a nested subquery in HAVING refers to the subquery around it, also when
-- the queries read the same table, so that it can have the expression ID of a column of the
-- outer query
CREATE TABLE regionSalesPq USING parquet AS SELECT * FROM regionSales;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount > 90 AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount >= MAX(r.amount) AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.region = r.region AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

-- Under spark.sql.optimizer.decorrelateInnerQuery.enabled=false, an EXISTS, IN or LATERAL subquery
-- whose HAVING compares a grouping column with a column of the outer query other than by equality
-- fails, as with a plain GROUP BY: the HAVING is evaluated before the window functions, where only
-- the decorrelation that this setting turns off allows such a predicate
CREATE TEMPORARY VIEW outerT AS SELECT * FROM VALUES
  ('east', 100L), ('west', 1000L), ('north', 10L)
  AS outerT(x, y);

SET spark.sql.optimizer.decorrelateInnerQuery.enabled=false;

SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x)
ORDER BY x;

SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY region
  HAVING region > outerT.x)
ORDER BY x;

SELECT x, y FROM outerT WHERE x IN (
  SELECT IF(COUNT(*) OVER () > 0, region, NULL) AS m
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region >= outerT.x)
ORDER BY x;

SELECT x, region, cnt FROM outerT, LATERAL (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x)
ORDER BY x, region;

RESET spark.sql.optimizer.decorrelateInnerQuery.enabled;

-- ... and so does an EXISTS or IN subquery under
-- spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled=true
SET spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled=true;

SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x)
ORDER BY x;

SELECT x, y FROM outerT WHERE x IN (
  SELECT IF(COUNT(*) OVER () > 0, region, NULL) AS m
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region >= outerT.x)
ORDER BY x;

RESET spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled;

-- A grouping column that is not in the SELECT list, in grouping() and in correlated subqueries
SELECT SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING GROUPING(region) = 0
ORDER BY rnk;

SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY revenue;

SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING (SELECT MAX(s.amount) FROM regionSales s WHERE s.region = r.region) > 50
ORDER BY revenue;

SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) AND
  COUNT(*) > 1L
ORDER BY revenue;

-- A grand total with window functions keeps the grouping functions in HAVING and ORDER BY
SELECT SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0;

SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L AND MAX(amount) > 50;

SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales
WHERE amount > 1000
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

-- An aggregate function in HAVING over a grand total with window functions
SELECT SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING SUM(amount) > 100L;

-- A grand total keeps the grouping functions in HAVING and QUALIFY when a SQL function, a lateral
-- column alias or QUALIFY rewrites its aggregate
CREATE TEMPORARY FUNCTION plus_one(x BIGINT) RETURNS BIGINT RETURN x + 1;

SELECT plus_one(SUM(amount)) AS revenue,
       RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0;

SELECT plus_one(SUM(amount)) AS revenue,
       RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0;

SELECT SUM(amount) AS revenue, revenue * 2 AS doubled,
       RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0;

-- A grand total returns one row also when it computes no aggregate function, except as a window
-- function, and everything else that it computes is built only from calls of SQL functions
-- without arguments: with a grouping function in HAVING, QUALIFY or ORDER BY, without one,
-- without GROUP BY, and over an empty input ...
CREATE TEMPORARY FUNCTION one() RETURNS INT RETURN 1;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0L;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
WHERE c > 5
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
WHERE c > 5
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
WHERE c > 5
HAVING true;

-- ... also when the calls are operands of operators and of other functions, inputs of a window
-- function, or calls of a SQL function whose parameter has a default, and when an item with a
-- window function or the HAVING condition has a literal ...
CREATE TEMPORARY FUNCTION one_or(x INT DEFAULT 1) RETURNS INT RETURN x;

SELECT -one() AS x, upper(plus_one(one())) AS y
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x, RANK() OVER (ORDER BY one()) AS r
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());

SELECT one_or() AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x, COUNT(*) OVER () + 1 AS cnt
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING one() + 1 > 0;

DROP TEMPORARY FUNCTION one_or;

-- ... as does a grand total that computes a literal, a SQL function without arguments together
-- with an aggregate function, also one in HAVING, or a grouping function, a SQL function of a
-- literal, or a call with a literal operand, also in an input of a window function or added by lpad
SELECT 1 AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x, SUM(c) AS s, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x, GROUPING_ID() AS g, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());

SELECT plus_one(1) AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() + 1 AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING SUM(c) > 0;

SELECT one() AS x, RANK() OVER (ORDER BY one() + 1) AS r
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT lpad(one(), one()) AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

-- Such an aggregation returns one row in a subquery too, as with a literal: a correlated scalar
-- subquery returns 1 also for north, which no row of t2 matches, EXISTS and IN keep every row of
-- the outer query, NOT EXISTS keeps none, a LATERAL subquery returns one row for each row of the
-- outer query, and an uncorrelated scalar subquery returns 1
CREATE TEMPORARY VIEW t2 AS SELECT * FROM VALUES
  ('east', 1), ('east', 2), ('west', 3)
  AS t2(k, v);

SELECT x, (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true) AS v
FROM outerT ORDER BY x;

SELECT x, (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true) AS v
FROM outerT ORDER BY x;

SELECT x FROM outerT WHERE EXISTS (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x FROM outerT WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x FROM outerT WHERE NOT EXISTS (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x FROM outerT WHERE NOT EXISTS (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x FROM outerT WHERE 1 IN (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x FROM outerT WHERE 1 IN (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x, v FROM outerT, LATERAL (SELECT one() AS v FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT x, v FROM outerT, LATERAL (SELECT 1 AS v FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT (SELECT one() FROM t2 HAVING true) AS v;

SELECT (SELECT 1 FROM t2 HAVING true) AS v;

-- With spark.sql.legacy.sqlFunctions.dropEmptyGlobalAggregate, such an aggregation without
-- GROUP BY is replaced by its input, as before Spark 4.5: it returns one row per input row and no
-- row for an empty input, and its window functions see all these rows; in a subquery, NOT EXISTS
-- keeps north, and an uncorrelated scalar subquery fails with more than one row, ...
SET spark.sql.legacy.sqlFunctions.dropEmptyGlobalAggregate=true;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
WHERE c > 5
HAVING true;

SELECT -one() AS x, upper(plus_one(one())) AS y
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
HAVING true;

SELECT x FROM outerT WHERE NOT EXISTS (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;

SELECT (SELECT one() FROM t2 HAVING true) AS v;

-- ... while a grand total of GROUPING SETS (()) returns one row, as without this setting, also
-- with window functions, and a grouping function in its HAVING, ORDER BY or QUALIFY is evaluated
-- for the grand total, as for a grand total that computes a literal
SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());

SELECT one() AS x, RANK() OVER (ORDER BY one()) AS r
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0L;

SELECT plus_one(SUM(amount)) AS revenue,
       RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT plus_one(SUM(amount)) AS revenue,
       RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0;

SELECT 1 AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

RESET spark.sql.legacy.sqlFunctions.dropEmptyGlobalAggregate;

-- A grouping function without GROUP BY is still an error
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales
HAVING GROUPING_ID() = 0L;

-- Without window functions, in the fixed-point analyzer: a correlated subquery in HAVING over
-- ROLLUP, and a grand total with grouping_id() and an aggregate function in HAVING
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;

SELECT region, SUM(amount) AS revenue
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY region;

SELECT SUM(amount) AS revenue
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L AND MAX(amount) > 50;

-- ... a correlated subquery in HAVING when the SELECT list has the grouping column only under an
-- alias, also with the outer reference qualified with the table name, with a correlated IN
-- subquery, with several grouping columns and an outer aggregate function in one subquery, and
-- with two subqueries in the condition
SELECT region AS rg, SUM(amount) AS revenue
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region AS rg, SUM(amount) AS revenue
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING NOT EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region AS rg, SUM(amount) AS revenue
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING r.region IN (SELECT s.region FROM regionSales s WHERE s.amount > 50)
ORDER BY rg;

SELECT region AS rg, SUM(amount) AS revenue
FROM regionSales r
GROUP BY CUBE(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region AS r, SUM(amount) AS s
FROM regionSales
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales t WHERE t.region = regionSales.region AND t.amount > 50)
ORDER BY r;

SELECT region AS rg, SUM(amount) AS revenue
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING 'q1' IN (SELECT s.quarter FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region AS rg, quarter AS q, SUM(amount) AS revenue
FROM regionSales r
GROUP BY CUBE(region, quarter)
HAVING EXISTS (SELECT 1 FROM regionSales s
               WHERE s.region = r.region AND s.quarter = r.quarter AND s.amount >= MAX(r.amount))
ORDER BY rg, q;

SELECT region AS rg, SUM(amount) AS revenue
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) AND
  NOT EXISTS (SELECT 1 FROM regionSales t WHERE t.region = r.region AND t.quarter = 'q2')
ORDER BY rg;

-- ... a correlated scalar subquery in HAVING, also over CUBE when the SELECT list has the grouping
-- column only under an alias, and an outer aggregate function, which reads the input column, next
-- to an outer reference to the grouping column, so that the grand total passes
SELECT region, SUM(amount) AS s
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING region = (SELECT MAX(s.region) FROM regionSales s WHERE s.region = r.region)
ORDER BY region;

SELECT region AS rg, quarter, SUM(amount) AS s
FROM regionSales r
GROUP BY CUBE(region, quarter)
HAVING quarter = (SELECT MIN(s.quarter) FROM regionSales s WHERE s.region = r.region)
ORDER BY rg, quarter;

SELECT region, SUM(amount) AS s
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s
               WHERE (s.region = r.region OR r.region IS NULL) AND s.region >= MAX(r.region))
ORDER BY region;

-- ... a nested correlated subquery in HAVING when the queries read the same table
SELECT region, SUM(amount) AS revenue
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount > 90 AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

SELECT region, SUM(amount) AS revenue
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount >= MAX(r.amount) AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

SELECT region, SUM(amount) AS revenue
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.region = r.region AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

-- ... a grand total with grouping_id() in HAVING or ORDER BY when a lateral column alias or a SQL
-- function rewrites its aggregate, or in ORDER BY when the SELECT list has a generator
SELECT SUM(amount) AS revenue, revenue * 2 AS doubled
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT SUM(amount) AS revenue, revenue * 2 AS doubled
FROM regionSales
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT plus_one(SUM(amount)) AS revenue
FROM regionSales
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT plus_one(SUM(amount)) AS revenue
FROM regionSales
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

SELECT explode(array(SUM(amount))) AS revenue
FROM regionSales
GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();

RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;

-- With the legacy behavior, HAVING can be evaluated after the window functions
SET spark.sql.analyzer.havingBeforeWindowFunctions.enabled=false;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
       COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY rnk;

SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING rnk <= 2
ORDER BY rnk;

-- ... also when a name in HAVING is the alias of a window function and a grouping column, which
-- resolves to the grouping column
SELECT region AS r, SUM(amount) AS s,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS region
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY r;

-- With the legacy behavior, a name in the HAVING of a subquery that is the alias of a window
-- function and a column of the outer query resolves to the window function: the groups ranked 1
-- and 2 pass although o.rnk is 3
SELECT * FROM VALUES (3) AS o(rnk)
WHERE EXISTS (SELECT region, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
              FROM regionSales
              GROUP BY ROLLUP(region)
              HAVING rnk <= 2);

-- With the legacy behavior, a name in HAVING that is the alias of a window function and the name
-- of a function that can be called without parentheses resolves to the window function, which is
-- NULL for the first row, the grand total
SELECT region, LAG(SUM(amount)) OVER (ORDER BY region) AS current_date
FROM regionSales
GROUP BY ROLLUP(region)
HAVING current_date IS NULL
ORDER BY region;

-- With the legacy behavior, a name in HAVING can resolve to a column generated to compute the
-- window functions, and is ambiguous if a column of the SELECT list has the same name
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING _w0 > 100
ORDER BY region;

SELECT region, SUM(amount) AS _w0,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING _w0 > 100
ORDER BY region;

-- ... also a name that an IDENTIFIER clause builds or that is in a lambda function, and a name
-- that is resolved again together with a column that HAVING can only use as a SELECT alias: a
-- SELECT alias named `_w0` is then ambiguous, and a session variable named `_w0` is not read
SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING IDENTIFIER('_w0') > 100
ORDER BY region;

SELECT region, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING exists(array(100), x -> x < _w0)
ORDER BY region;

SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100L AND amount > 50
ORDER BY region;

SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 > 100 AND amount > 50
ORDER BY region;

DECLARE OR REPLACE VARIABLE _w0 INT DEFAULT 1;

SELECT region, SUM(amount) AS revenue, MAX(amount) AS amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY ROLLUP(region)
HAVING _w0 = 1 AND amount > 50
ORDER BY region;

DROP TEMPORARY VARIABLE _w0;

-- With the legacy behavior, a name in the ORDER BY or QUALIFY clause of such a query can resolve to
-- a generated column: ORDER BY `_w0` sorts by the generated column of that name, here SUM(amount),
-- instead of by the grouping column or failing, and QUALIFY `_w0` fails
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT region AS _w0, amount FROM regionSales)
GROUP BY _w0
HAVING MAX(amount) > 0
ORDER BY _w0;

SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT length(region) AS _w0, amount FROM regionSales)
GROUP BY _w0
HAVING MAX(amount) > 0
QUALIFY _w0 = 4;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
ORDER BY _w0;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY _w0;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
QUALIFY _w0 > 100;

SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
QUALIFY _w0 > 100;

-- With the legacy behavior, SORT BY `_w0` sorts by the generated column too, and QUALIFY `_w0`
-- next to a SELECT alias of that name fails as ambiguous
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
SORT BY _w0;

SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING MAX(amount) > 0
QUALIFY _w0 > 100;

SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
QUALIFY _w0 > 100;

-- With the legacy behavior, the error for a name that cannot be resolved proposes the columns
-- generated to compute the window functions, also if HAVING can see only generated columns
SELECT region, SUM(amount) AS revenue,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales
GROUP BY region
HAVING rnkk <= 2;

SELECT SUM(SUM(amount)) OVER () AS total
FROM regionSales
GROUP BY region
HAVING nosuch > 1;

-- With the legacy behavior, a lateral column alias can be used together with window functions
-- and HAVING, here with the window functions partitioned by the column that HAVING filters on
SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
       RANK() OVER (PARTITION BY region ORDER BY SUM(amount)) AS r
FROM regionSales
GROUP BY ROLLUP(region)
HAVING region IS NOT NULL
ORDER BY region;

-- With the legacy behavior, a correlated subquery in HAVING also refers to the grouping column
-- when the SELECT list has it only under an alias, and an outer reference of a nested subquery
-- refers to the subquery around it. An aggregate function of the outer query in a subquery fails,
-- as HAVING is evaluated after the window functions.
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount > 90 AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount >= MAX(r.amount) AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.region = r.region AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

-- With the legacy behavior, an EXISTS, IN or LATERAL subquery whose HAVING compares a grouping
-- column with a column of the outer query other than by equality works under
-- spark.sql.optimizer.decorrelateInnerQuery.enabled=false, ...
SET spark.sql.optimizer.decorrelateInnerQuery.enabled=false;

SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x)
ORDER BY x;

SELECT x, y FROM outerT WHERE x IN (
  SELECT IF(COUNT(*) OVER () > 0, region, NULL) AS m
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region >= outerT.x)
ORDER BY x;

SELECT x, region, cnt FROM outerT, LATERAL (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x)
ORDER BY x, region;

RESET spark.sql.optimizer.decorrelateInnerQuery.enabled;

-- ... and an EXISTS or IN subquery of that kind under
-- spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled=true
SET spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled=true;

SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x)
ORDER BY x;

SELECT x, y FROM outerT WHERE x IN (
  SELECT IF(COUNT(*) OVER () > 0, region, NULL) AS m
  FROM regionSales GROUP BY ROLLUP(region)
  HAVING region >= outerT.x)
ORDER BY x;

RESET spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled;

-- ... and without window functions, in the fixed-point analyzer
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;

SELECT region, SUM(amount) AS revenue
FROM regionSalesPq r
GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount > 90 AND
  EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;

-- With the legacy behavior, a name in HAVING that is the alias of a window function resolves to
-- the window function also when a local variable of a SQL script has that name
--QUERY-DELIMITER-START
BEGIN
  DECLARE rnk INT DEFAULT 1;
  SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
  FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2 ORDER BY region;
END;
--QUERY-DELIMITER-END

-- With the legacy behavior, the window functions also see the groups that HAVING removes under
-- spark.sql.legacy.keepInputColumnCoercionOnReResolution too
SET spark.sql.legacy.keepInputColumnCoercionOnReResolution=true;

SELECT region, MAX(amount) AS amount, COUNT(*) OVER () AS cnt
FROM regionSales
GROUP BY ROLLUP(region)
HAVING amount > 50
ORDER BY region;

RESET spark.sql.legacy.keepInputColumnCoercionOnReResolution;

-- With the legacy behavior too, a grand total whose SELECT list computes nothing but a SQL
-- function without arguments apart from window functions returns one row
SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;

SELECT one() AS x, COUNT(*) OVER () AS cnt
FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (())
QUALIFY GROUPING_ID() = 0L;

RESET spark.sql.analyzer.havingBeforeWindowFunctions.enabled;


-- Clean up temporary views, the table and the temporary functions
DROP VIEW testData;
DROP VIEW courseSales;
DROP VIEW gidSrc;
DROP VIEW aggSrc;
DROP VIEW pairAb;
DROP VIEW qualSrc;
DROP VIEW triStr;
DROP VIEW subOuter3;
DROP VIEW subOuter4;
DROP VIEW notInOuter;
DROP VIEW exprOuter;
DROP VIEW cubeStr;
DROP VIEW localOuter;
DROP VIEW sub12;
DROP VIEW sub13;
DROP VIEW sub1132;
DROP VIEW one3;
DROP VIEW maxW;
DROP VIEW zeroDummy;
DROP VIEW nums3;
DROP VIEW wide34;
DROP VIEW structThree;
DROP VIEW structOne;
DROP VIEW structNested;
DROP VIEW distSrc;
DROP VIEW regionSales;
DROP VIEW outerT;
DROP VIEW t2;
DROP TABLE regionSalesPq;
DROP TEMPORARY FUNCTION plus_one;
DROP TEMPORARY FUNCTION one;
