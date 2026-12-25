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


-- HAVING is evaluated before the window functions, which see only the groups that HAVING keeps,
-- for a grouping column (ROLLUP, GROUPING SETS), a SELECT alias (CUBE) or an unselected aggregate
CREATE TEMPORARY VIEW regionSales AS SELECT * FROM VALUES ('east', 'q1', 100), ('east', 'q2', 50),
  ('west', 'q1', 80), ('west', 'q2', 40), ('north', 'q1', 60), ('south', 'q1', 30),
  ('south', 'q2', 10) AS regionSales(region, quarter, amount);
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region) HAVING region IS NOT NULL
ORDER BY rnk;
SELECT region, MAX(amount) AS max_amount, RANK() OVER (ORDER BY MAX(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY CUBE(region) HAVING max_amount < 100
ORDER BY rnk;
SELECT region, quarter, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS ((region), (quarter))
HAVING region IS NOT NULL ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region) HAVING COUNT(*) > 1L
ORDER BY rnk;

-- Several window specifications, QUALIFY, an IN subquery, LAG, GROUPING_ID() and SELECT DISTINCT
SELECT region, quarter, SUM(amount) AS revenue,
  RANK() OVER (PARTITION BY region ORDER BY SUM(amount) DESC) AS rnk_in_region,
  COUNT(*) OVER (PARTITION BY region) AS cnt_in_region, SUM(SUM(amount)) OVER () AS total
FROM regionSales GROUP BY ROLLUP(region, quarter) HAVING quarter IS NOT NULL
ORDER BY region, quarter;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING region IS NOT NULL QUALIFY rnk <= 2 ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region)
HAVING region IN (SELECT region FROM regionSales WHERE amount >= 60) ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, LAG(SUM(amount)) OVER (ORDER BY region) AS prev_revenue
FROM regionSales GROUP BY ROLLUP(region) HAVING region IS NOT NULL ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region) HAVING GROUPING_ID() = 0L
ORDER BY rnk;
SELECT DISTINCT COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region)
HAVING region IS NOT NULL ORDER BY cnt;

-- HAVING cannot reference the alias of a window function, as with a plain GROUP BY
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2 ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY region HAVING rnk <= 2;

-- The error proposes a SELECT alias `_w0` but no generated column, so none when only those exist
SELECT region, SUM(amount) AS _w0, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales
GROUP BY ROLLUP(region) HAVING rnk <= 2;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY region HAVING rnkk <= 2;
SELECT SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region HAVING nosuch > 1;

-- HAVING cannot name the `_w0` of an aggregate next to a window function; repeat the expression
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share FROM regionSales
GROUP BY ROLLUP(region) HAVING _w0 > 100;
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share FROM regionSales
GROUP BY ROLLUP(region) HAVING nosuch > 1;
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share FROM regionSales GROUP BY region
HAVING _w0 > 100;
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share FROM regionSales GROUP BY region
HAVING nosuch > 1;
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share FROM regionSales
GROUP BY ROLLUP(region) HAVING SUM(amount) > 100;
SELECT region, SUM(amount) / SUM(SUM(amount)) OVER () AS share FROM regionSales GROUP BY region
HAVING SUM(amount) > 100;

-- A window alias also fails with an implicit cast or an aggregate, named as HAVING spells it
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2L ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2 AND COUNT(*) > 1L ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING RNK <= 2 ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY region HAVING RNK <= 2 ORDER BY region;

-- A name in HAVING never resolves to a generated `_w0`: it fails, or resolves to a SELECT alias
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY region HAVING _w0 > 100 ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS _w0
FROM regionSales GROUP BY ROLLUP(region) HAVING _w0 <= 2 ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS _w0
FROM regionSales GROUP BY region HAVING _w0 <= 2 ORDER BY region;
SELECT region, SUM(amount) AS _w0, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales
GROUP BY ROLLUP(region) HAVING _w0 > 100 ORDER BY region;
SELECT region, SUM(amount) AS _w0, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales
GROUP BY region HAVING _w0 > 100 ORDER BY region;

-- The same for the SELECT aliases `_w0` and `_w0_1`, a grouping column named `_w0`, also when a
-- function in HAVING delays the resolution, a generated `_W0` or `_w1`, and a subquery in HAVING
SELECT region, SUM(amount) AS _w0, MAX(amount) AS _w0_1,
  RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales GROUP BY region
HAVING _w0 > 100 AND _w0_1 > 50 ORDER BY region;
SELECT _w0, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM (SELECT region AS _w0, amount FROM regionSales) GROUP BY ROLLUP(_w0) HAVING _w0 IS NOT NULL
ORDER BY _w0;
SELECT _w0, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM (SELECT region AS _w0, amount FROM regionSales) GROUP BY _w0 HAVING _w0 IS NOT NULL
ORDER BY _w0;
SELECT _w0, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM (SELECT region AS _w0, amount FROM regionSales) GROUP BY ROLLUP(_w0)
HAVING upper(_w0) IS NOT NULL ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn FROM regionSales GROUP BY ROLLUP(region)
HAVING _W0 > 100;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn FROM regionSales GROUP BY ROLLUP(region)
HAVING _w1 > 100;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn FROM regionSales GROUP BY region HAVING _W0 > 100;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  ROW_NUMBER() OVER (ORDER BY MAX(amount)) AS rn FROM regionSales GROUP BY region HAVING _w1 > 100;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS _w0
FROM regionSales GROUP BY region HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount > _w0)
ORDER BY region;
SELECT region, SUM(amount) AS _w0, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales
GROUP BY region HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount > _w0) ORDER BY region;

-- The same for a name that IDENTIFIER builds from a literal, a session variable or a function, ...
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING IDENTIFIER('_w0') > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING IDENTIFIER('_w0') > 100 ORDER BY region;
DECLARE OR REPLACE VARIABLE colName STRING DEFAULT '_w0';
DECLARE OR REPLACE VARIABLE colPrefix STRING DEFAULT '_w';
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING IDENTIFIER(colName) > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING IDENTIFIER(colName) > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING IDENTIFIER(concat(colPrefix, '0')) > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING IDENTIFIER(concat(colPrefix, '0')) > 100 ORDER BY region;
DROP TEMPORARY VARIABLE colName;
DROP TEMPORARY VARIABLE colPrefix;

-- ... or a parameter marker, also bound by the analyzer, in a subquery or as a table function name
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY ROLLUP(region) HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;
SET spark.sql.legacy.parameterSubstitution.constantsOnly=true;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY ROLLUP(region) HAVING IDENTIFIER(:c) > 100 ORDER BY region' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount < IDENTIFIER(:c))
  ORDER BY region' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING EXISTS (SELECT 1 FROM IDENTIFIER(:f)(array(_w0)) AS t(v) WHERE v > 100)
  ORDER BY region' USING 'explode' AS f;

-- ... while a parameter marker without a value fails as without window functions
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING IDENTIFIER(:c) > 100;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING IDENTIFIER(:c) > 100;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100' USING '_w0' AS d;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY ROLLUP(region) HAVING IDENTIFIER(:c) > 100' USING '_w0' AS d;
SELECT * FROM VALUES (1) AS o(x) WHERE EXISTS (SELECT region, SUM(SUM(amount)) OVER () AS total
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100);
SELECT region, SUM(amount) AS total FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100;
RESET spark.sql.legacy.parameterSubstitution.constantsOnly;

-- ... in a subquery of HAVING and the arguments of an IDENTIFIER table function (region resolves)
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount < IDENTIFIER('_w0')) ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.amount < IDENTIFIER('_w0')) ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING EXISTS (SELECT 1 FROM IDENTIFIER('explode')(array(_w0)) AS t(v) WHERE v > 100)
ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING EXISTS (SELECT 1 FROM IDENTIFIER('explode')(array(region)) AS t(v) WHERE v = 'east')
ORDER BY region;

-- An IDENTIFIER clause still resolves to a SELECT alias or a grouping column, also an alias `_w0`
SELECT region, SUM(amount) AS revenue, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY region HAVING IDENTIFIER('revenue') > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING IDENTIFIER('region') IS NOT NULL ORDER BY region;
SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY ROLLUP(region) HAVING IDENTIFIER('_w0') > 100 ORDER BY region;

-- The same when the analyzer evaluates the argument of IDENTIFIER only after the window functions
-- are extracted: an optional reference that names no column, or one to a variable, ...
SET spark.sql.optionalReferences.enabled=true;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING IDENTIFIER(coalesce(nosuch?, '_w0')) > 100 ORDER BY region;
DECLARE OR REPLACE VARIABLE v STRING DEFAULT '_w0';
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING IDENTIFIER(coalesce(v?, 'x')) > 100 ORDER BY region;
DROP TEMPORARY VARIABLE v;
RESET spark.sql.optionalReferences.enabled;

-- ... or a parameter marker under constantsOnly in a HAVING in a scalar subquery of the SELECT
-- list, an EXISTS or IN subquery of WHERE, a derived table, a subquery of HAVING or a CTE
SET spark.sql.legacy.parameterSubstitution.constantsOnly=true;
EXECUTE IMMEDIATE 'SELECT (SELECT COUNT(*) FROM (SELECT region, SUM(SUM(amount)) OVER () AS total
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)) AS n' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT * FROM VALUES (1) AS o(x) WHERE EXISTS (SELECT region,
  SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)'
  USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT * FROM VALUES (1) AS o(x) WHERE x IN (SELECT COUNT(*) - 1 FROM
  (SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
  HAVING IDENTIFIER(:c) > 100))' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT COUNT(*) AS n FROM (SELECT region, SUM(SUM(amount)) OVER () AS total
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)' USING '_w0' AS c;
EXECUTE IMMEDIATE 'SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING EXISTS (SELECT 1 FROM (SELECT region, SUM(SUM(amount)) OVER () AS t2
  FROM regionSales GROUP BY region HAVING IDENTIFIER(:c) > 100)) ORDER BY region'
  USING '_w0' AS c;
EXECUTE IMMEDIATE 'WITH w AS (SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales
  GROUP BY region HAVING IDENTIFIER(:c) > 100) SELECT COUNT(*) AS n FROM w' USING '_w0' AS c;
RESET spark.sql.legacy.parameterSubstitution.constantsOnly;

-- The same for a name in a lambda function
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING exists(array(100), x -> x < _w0) ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY ROLLUP(region)
HAVING exists(array(100), x -> x < _w0) ORDER BY region;

-- The same for `_w0` resolved again with `amount`, which HAVING can use only as a SELECT alias
SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
  RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales GROUP BY ROLLUP(region)
HAVING _w0 > 100L AND amount > 50 ORDER BY region;
SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
  RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales GROUP BY ROLLUP(region)
HAVING _w0 > 100 AND amount > 50 ORDER BY region;
DECLARE OR REPLACE VARIABLE _w0 INT DEFAULT 1;
SELECT region, SUM(amount) AS revenue, MAX(amount) AS amount,
  RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales GROUP BY ROLLUP(region)
HAVING _w0 = 1 AND amount > 50 ORDER BY region;
DROP TEMPORARY VARIABLE _w0;

-- ORDER BY and QUALIFY `_w0` resolve to a grouping column `_w0`, not a generated one, or fail
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM (SELECT region AS _w0, amount
  FROM regionSales) GROUP BY _w0 HAVING MAX(amount) > 0 ORDER BY _w0;
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM (SELECT region AS _w0, amount
  FROM regionSales) GROUP BY ROLLUP(_w0) HAVING _w0 IS NOT NULL ORDER BY _w0;
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM (SELECT length(region) AS _w0,
  amount FROM regionSales) GROUP BY _w0 HAVING MAX(amount) > 0 QUALIFY _w0 = 4;
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM (SELECT length(region) AS _w0,
  amount FROM regionSales) GROUP BY ROLLUP(_w0) HAVING _w0 IS NOT NULL QUALIFY _w0 = 4;
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING MAX(amount) > 0 ORDER BY _w0;
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY ROLLUP(region) HAVING region IS NOT NULL ORDER BY _w0;
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING MAX(amount) > 0 QUALIFY _w0 > 100;
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY ROLLUP(region) HAVING region IS NOT NULL QUALIFY _w0 > 100;

-- The same for SORT BY, DISTRIBUTE BY and CLUSTER BY; to sort on the value, alias its expression
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING MAX(amount) > 0 SORT BY _w0;
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING MAX(amount) > 0 DISTRIBUTE BY _w0;
SELECT region, MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total FROM regionSales GROUP BY region
HAVING MAX(amount) > 0 CLUSTER BY _w0;
SELECT region, MAX(amount) AS m, SUM(amount) AS s, SUM(SUM(amount)) OVER () AS total
FROM regionSales GROUP BY region HAVING MAX(amount) > 0 ORDER BY s;

-- QUALIFY resolves the name to a SELECT alias `_w0`, which was ambiguous with the generated column
SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY region HAVING MAX(amount) > 0 QUALIFY _w0 > 100;
SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY ROLLUP(region) HAVING region IS NOT NULL QUALIFY _w0 > 100;

-- Without a HAVING clause, the generated columns stay in the name lookup: ORDER BY `_w0` sorts by
-- the generated SUM(amount), and QUALIFY `_w0` fails, also next to a SELECT alias of that name
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT region AS _w0, amount FROM regionSales) GROUP BY _w0 ORDER BY _w0;
SELECT MAX(amount) AS m, SUM(SUM(amount)) OVER () AS total
FROM (SELECT length(region) AS _w0, amount FROM regionSales) GROUP BY _w0 QUALIFY _w0 = 4;
SELECT region, SUM(amount) AS _w0, SUM(SUM(amount)) OVER () AS total FROM regionSales
GROUP BY region QUALIFY _w0 > 100;

-- Under keepInputColumnCoercionOnReResolution too, the windows see only the kept groups, a window
-- alias that is an input column fails, and `_w0` resolves to the alias, not to MIN(amount)'s column
SET spark.sql.legacy.keepInputColumnCoercionOnReResolution=true;
SELECT region, MAX(amount) AS amount, COUNT(*) OVER () AS cnt FROM regionSales
GROUP BY ROLLUP(region) HAVING amount > 50 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS amount FROM regionSales GROUP BY ROLLUP(region)
HAVING amount > 100 ORDER BY region;
SELECT region, SUM(amount) AS _w0, MAX(amount) AS amount,
  RANK() OVER (ORDER BY MIN(amount) DESC) AS rnk FROM regionSales GROUP BY ROLLUP(region)
HAVING _w0 > 100 AND amount > 50 ORDER BY region;
RESET spark.sql.legacy.keepInputColumnCoercionOnReResolution;

-- A window alias in HAVING resolves to a session variable, a local variable of a SQL script, an
-- outer column (no group passes for o.rnk 3) or current_date (never NULL), as with GROUP BY
DECLARE OR REPLACE VARIABLE rnk INT DEFAULT 1;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2 ORDER BY region;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY region HAVING rnk <= 2 ORDER BY region;
DROP TEMPORARY VARIABLE rnk;
--QUERY-DELIMITER-START
BEGIN
  DECLARE rnk INT DEFAULT 1;
  SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
  FROM regionSales GROUP BY ROLLUP(region) HAVING rnk <= 2 ORDER BY region;
END;
--QUERY-DELIMITER-END
SELECT * FROM VALUES (3) AS o(rnk)
WHERE EXISTS (SELECT region, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales
  GROUP BY ROLLUP(region) HAVING rnk <= 2);
SELECT * FROM VALUES (1) AS o(rnk)
WHERE EXISTS (SELECT region, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales
  GROUP BY ROLLUP(region) HAVING rnk <= 2);
SELECT region, LAG(SUM(amount)) OVER (ORDER BY region) AS current_date FROM regionSales
GROUP BY ROLLUP(region) HAVING current_date IS NULL ORDER BY region;
SELECT region, LAG(SUM(amount)) OVER (ORDER BY region) AS current_date FROM regionSales
GROUP BY region HAVING current_date IS NULL ORDER BY region;

-- A window alias that is also an input column fails, and one that is a grouping column resolves
SELECT region, SUM(SUM(amount)) OVER () AS amount FROM regionSales GROUP BY ROLLUP(region)
HAVING amount > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS amount FROM regionSales GROUP BY region
HAVING amount > 100 ORDER BY region;
SELECT region, SUM(SUM(amount)) OVER () AS amount FROM regionSales GROUP BY CUBE(region)
HAVING amount > 100 AND COUNT(*) > 1L ORDER BY region;
SELECT region AS r, SUM(amount) AS s, RANK() OVER (ORDER BY SUM(amount) DESC) AS region
FROM regionSales GROUP BY ROLLUP(region) HAVING region IS NOT NULL ORDER BY r;
SELECT region AS r, SUM(amount) AS s, RANK() OVER (ORDER BY SUM(amount) DESC) AS region
FROM regionSales GROUP BY region HAVING region IS NOT NULL ORDER BY r;

-- A lateral column alias fails with window functions and HAVING, also partitioned by region
SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
  RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales GROUP BY ROLLUP(region)
HAVING region IS NOT NULL ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
  RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk FROM regionSales GROUP BY region
HAVING region IS NOT NULL ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, revenue * 2 AS doubled,
  RANK() OVER (PARTITION BY region ORDER BY SUM(amount)) AS r FROM regionSales
GROUP BY ROLLUP(region) HAVING region IS NOT NULL ORDER BY region;

-- A generator keeps the previous placement: windows see the grand total, HAVING a window alias
SELECT explode(array(region)) AS col, COUNT(*) OVER () AS cnt FROM regionSales
GROUP BY ROLLUP(region) HAVING col IS NOT NULL;
SELECT explode(array(region)) AS col, COUNT(*) OVER () AS cnt FROM regionSales
GROUP BY ROLLUP(region) HAVING cnt > 3;

-- grouping(col) and grouping_id(cols) in HAVING, also with a cast; a non-grouping column fails
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region) HAVING GROUPING(region) = 0
ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region) HAVING GROUPING(region) = 1
ORDER BY rnk;
SELECT region, quarter, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY CUBE(region, quarter)
HAVING GROUPING_ID(region, quarter) = 1 ORDER BY rnk;
SELECT region, quarter, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY CUBE(region, quarter)
HAVING GROUPING_ID(region, quarter) = 2 ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region)
HAVING GROUPING(region) = 0 AND MAX(amount) > 50 ORDER BY rnk;
SELECT region, quarter, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS ((region), (quarter))
HAVING GROUPING(region) = 0 ORDER BY rnk;
SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING GROUPING(region) = 0 ORDER BY GROUPING(region), rnk;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales
GROUP BY ROLLUP(region) HAVING GROUPING(quarter) = 0;

-- A correlated subquery in HAVING refers to the grouping column; an outer reference inside an
-- aggregate reads the input column, also next to one to the grouping column: the total passes
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND
  s.amount > 50) ORDER BY region;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING NOT EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND
  s.amount > 50) ORDER BY region;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING region IN (SELECT s.region FROM regionSales s
  WHERE s.region = r.region AND s.amount > 50) ORDER BY region;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales GROUP BY CUBE(region)
HAVING EXISTS (SELECT 1 FROM VALUES ('east'), ('west') AS t(r) WHERE t.r = region) ORDER BY region;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = MAX(r.region))
ORDER BY region;
SELECT region, SUM(amount) AS s, COUNT(*) OVER () AS cnt FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE (s.region = r.region OR r.region IS NULL) AND
  s.region >= MAX(r.region)) ORDER BY region;

-- ... also with the grouping column only under an alias, IN subqueries, a scalar subquery over
-- CUBE, a qualified outer reference, several grouping columns, and two subqueries
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING NOT EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND
  s.amount > 50) ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING r.region IN (SELECT s.region FROM regionSales s WHERE s.amount > 50)
ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING 'q1' IN (SELECT s.quarter FROM regionSales s
  WHERE s.region = r.region AND s.amount > 50) ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r GROUP BY CUBE(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) ORDER BY rg;
SELECT region AS rg, quarter, SUM(amount) AS s, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY CUBE(region, quarter) HAVING quarter = (SELECT MIN(s.quarter) FROM regionSales s
  WHERE s.region = r.region) ORDER BY rg, quarter;
SELECT region AS r, SUM(amount) AS s, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk
FROM regionSales GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSales t
  WHERE t.region = regionSales.region AND t.amount > 50) ORDER BY r;
SELECT region AS rg, quarter AS q, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt
FROM regionSales r GROUP BY CUBE(region, quarter) HAVING EXISTS (SELECT 1 FROM regionSales s
  WHERE s.region = r.region AND s.quarter = r.quarter AND s.amount >= MAX(r.amount)) ORDER BY rg, q;
SELECT region AS rg, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r
GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region
  AND s.amount > 50) AND NOT EXISTS (SELECT 1 FROM regionSales t WHERE t.region = r.region AND
  t.quarter = 'q2') ORDER BY rg;

-- A nested subquery's outer reference refers to the subquery around it, also over the same table
CREATE TABLE regionSalesPq USING parquet AS SELECT * FROM regionSales;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSalesPq r
GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount > 90
  AND EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSalesPq r
GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount >= MAX(r.amount)
  AND EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;
SELECT region, SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSalesPq r
GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.region = r.region
  AND EXISTS (SELECT 1 FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2'))
ORDER BY region;

-- With decorrelateInnerQuery off (EXISTS, IN, LATERAL) or the legacy count handling (EXISTS, IN),
-- a HAVING comparing a grouping column with an outer column other than by equality fails
CREATE TEMPORARY VIEW outerT AS SELECT *
FROM VALUES ('east', 100L), ('west', 1000L), ('north', 10L) AS outerT(x, y);
SET spark.sql.optimizer.decorrelateInnerQuery.enabled=false;
SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x) ORDER BY x;
SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt FROM regionSales GROUP BY region HAVING region > outerT.x)
ORDER BY x;
SELECT x, y FROM outerT WHERE x IN (
  SELECT IF(COUNT(*) OVER () > 0, region, NULL) AS m FROM regionSales GROUP BY ROLLUP(region)
  HAVING region >= outerT.x) ORDER BY x;
SELECT x, region, cnt FROM outerT, LATERAL (
  SELECT region, COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x) ORDER BY x, region;
RESET spark.sql.optimizer.decorrelateInnerQuery.enabled;
SET spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled=true;
SELECT x, y FROM outerT WHERE EXISTS (
  SELECT region, COUNT(*) OVER () AS cnt FROM regionSales GROUP BY ROLLUP(region)
  HAVING region > outerT.x) ORDER BY x;
SELECT x, y FROM outerT WHERE x IN (
  SELECT IF(COUNT(*) OVER () > 0, region, NULL) AS m FROM regionSales GROUP BY ROLLUP(region)
  HAVING region >= outerT.x) ORDER BY x;
RESET spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled;

-- A grouping column that is not in the SELECT list, in grouping() and in correlated subqueries
SELECT SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk FROM regionSales
GROUP BY ROLLUP(region) HAVING GROUPING(region) = 0 ORDER BY rnk;
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY revenue;
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r GROUP BY ROLLUP(region)
HAVING (SELECT MAX(s.amount) FROM regionSales s WHERE s.region = r.region) > 50 ORDER BY revenue;
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) AND
  COUNT(*) > 1L ORDER BY revenue;

-- A grand total with window functions and GROUPING_ID() or an aggregate in HAVING or ORDER BY
SELECT SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0;
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L AND MAX(amount) > 50;
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales WHERE amount > 1000
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS rnk,
  COUNT(*) OVER () AS cnt FROM regionSales GROUP BY GROUPING SETS (()) HAVING SUM(amount) > 100L;

-- ... also when a SQL function, a lateral column alias or QUALIFY rewrites its aggregate
CREATE TEMPORARY FUNCTION plus_one(x BIGINT) RETURNS BIGINT RETURN x + 1;
SELECT plus_one(SUM(amount)) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk FROM regionSales
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk FROM regionSales
GROUP BY GROUPING SETS (()) QUALIFY GROUPING_ID() = 0;
SELECT plus_one(SUM(amount)) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk FROM regionSales
GROUP BY GROUPING SETS (()) QUALIFY GROUPING_ID() = 0;
SELECT SUM(amount) AS revenue, revenue * 2 AS doubled, RANK() OVER (ORDER BY SUM(amount)) AS rnk
FROM regionSales GROUP BY GROUPING SETS (()) QUALIFY GROUPING_ID() = 0;

-- An aggregation of only calls of SQL functions without arguments, apart from window functions,
-- returns one row: with a grouping function, without one, without GROUP BY, for no input, ...
CREATE TEMPORARY FUNCTION one() RETURNS INT RETURN 1;
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) QUALIFY GROUPING_ID() = 0L;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) ORDER BY GROUPING_ID();
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c) WHERE c > 5
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) WHERE c > 5 GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) WHERE c > 5 HAVING true;

-- ... also with operators, other functions, a window input or a parameter default, and with a
-- literal next to a window function or in HAVING, ...
CREATE TEMPORARY FUNCTION one_or(x INT DEFAULT 1) RETURNS INT RETURN x;
SELECT -one() AS x, upper(plus_one(one())) AS y FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x, RANK() OVER (ORDER BY one()) AS r FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());
SELECT one_or() AS x FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x, COUNT(*) OVER () + 1 AS cnt FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) HAVING one() + 1 > 0;
DROP TEMPORARY FUNCTION one_or;

-- ... as do these controls: a literal, an aggregate, a grouping function, literal arguments, lpad
SELECT 1 AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
SELECT one() AS x, SUM(c) AS s, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT one() AS x, GROUPING_ID() AS g, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());
SELECT plus_one(1) AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT one() + 1 AS x FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) HAVING SUM(c) > 0;
SELECT one() AS x, RANK() OVER (ORDER BY one() + 1) AS r FROM VALUES (1), (2), (3) AS t(c)
HAVING true;
SELECT lpad(one(), one()) AS x FROM VALUES (1), (2), (3) AS t(c) HAVING true;

-- In subqueries too, as with a literal: scalar 1 also for north, EXISTS and IN keep every row,
-- NOT EXISTS none, LATERAL one row each, and an uncorrelated scalar subquery 1
CREATE TEMPORARY VIEW t2 AS SELECT * FROM VALUES ('east', 1), ('east', 2), ('west', 3) AS t2(k, v);
SELECT x, (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true) AS v FROM outerT ORDER BY x;
SELECT x, (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true) AS v FROM outerT ORDER BY x;
SELECT x FROM outerT WHERE EXISTS (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;
SELECT x FROM outerT WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true) ORDER BY x;
SELECT x FROM outerT WHERE NOT EXISTS (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;
SELECT x FROM outerT WHERE NOT EXISTS (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;
SELECT x FROM outerT WHERE 1 IN (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true) ORDER BY x;
SELECT x FROM outerT WHERE 1 IN (SELECT 1 FROM t2 WHERE t2.k = outerT.x HAVING true) ORDER BY x;
SELECT x, v FROM outerT, LATERAL (SELECT one() AS v FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;
SELECT x, v FROM outerT, LATERAL (SELECT 1 AS v FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;
SELECT (SELECT one() FROM t2 HAVING true) AS v;
SELECT (SELECT 1 FROM t2 HAVING true) AS v;

-- dropEmptyGlobalAggregate restores the replacement by the input without GROUP BY, while a grand
-- total of GROUPING SETS (()) returns one row with its grouping functions evaluated
SET spark.sql.legacy.sqlFunctions.dropEmptyGlobalAggregate=true;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) WHERE c > 5 HAVING true;
SELECT -one() AS x, upper(plus_one(one())) AS y FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c) HAVING true;
SELECT x FROM outerT WHERE NOT EXISTS (SELECT one() FROM t2 WHERE t2.k = outerT.x HAVING true)
ORDER BY x;
SELECT (SELECT one() FROM t2 HAVING true) AS v;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (());
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());
SELECT one() AS x, RANK() OVER (ORDER BY one()) AS r FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (());
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT one() AS x FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) ORDER BY GROUPING_ID();
SELECT one() AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c)
GROUP BY GROUPING SETS (()) QUALIFY GROUPING_ID() = 0L;
SELECT plus_one(SUM(amount)) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk FROM regionSales
GROUP BY GROUPING SETS (()) HAVING GROUPING_ID() = 0L;
SELECT plus_one(SUM(amount)) AS revenue, RANK() OVER (ORDER BY SUM(amount)) AS rnk FROM regionSales
GROUP BY GROUPING SETS (()) QUALIFY GROUPING_ID() = 0;
SELECT 1 AS x, COUNT(*) OVER () AS cnt FROM VALUES (1), (2), (3) AS t(c) GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
RESET spark.sql.legacy.sqlFunctions.dropEmptyGlobalAggregate;

-- A grouping function without GROUP BY is still an error
SELECT SUM(amount) AS revenue, COUNT(*) OVER () AS cnt FROM regionSales HAVING GROUPING_ID() = 0L;

-- Without window functions, in the fixed-point analyzer: correlated subqueries and grand totals
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;
SELECT region, SUM(amount) AS revenue FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY region;
SELECT SUM(amount) AS revenue FROM regionSales GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L AND MAX(amount) > 50;
SELECT region AS rg, SUM(amount) AS revenue FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue FROM regionSales r GROUP BY ROLLUP(region)
HAVING NOT EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue FROM regionSales r GROUP BY ROLLUP(region)
HAVING r.region IN (SELECT s.region FROM regionSales s WHERE s.amount > 50) ORDER BY rg;
SELECT region AS rg, SUM(amount) AS revenue FROM regionSales r GROUP BY CUBE(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) ORDER BY rg;
SELECT region AS r, SUM(amount) AS s FROM regionSales GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales t WHERE t.region = regionSales.region AND t.amount > 50)
ORDER BY r;
SELECT region AS rg, SUM(amount) AS revenue FROM regionSales r GROUP BY ROLLUP(region)
HAVING 'q1' IN (SELECT s.quarter FROM regionSales s WHERE s.region = r.region AND s.amount > 50)
ORDER BY rg;
SELECT region AS rg, quarter AS q, SUM(amount) AS revenue FROM regionSales r
GROUP BY CUBE(region, quarter) HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region
  AND s.quarter = r.quarter AND s.amount >= MAX(r.amount)) ORDER BY rg, q;
SELECT region AS rg, SUM(amount) AS revenue FROM regionSales r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSales s WHERE s.region = r.region AND s.amount > 50) AND
  NOT EXISTS (SELECT 1 FROM regionSales t WHERE t.region = r.region AND t.quarter = 'q2')
ORDER BY rg;
SELECT region, SUM(amount) AS s FROM regionSales r GROUP BY ROLLUP(region)
HAVING region = (SELECT MAX(s.region) FROM regionSales s WHERE s.region = r.region) ORDER BY region;
SELECT region AS rg, quarter, SUM(amount) AS s FROM regionSales r GROUP BY CUBE(region, quarter)
HAVING quarter = (SELECT MIN(s.quarter) FROM regionSales s WHERE s.region = r.region)
ORDER BY rg, quarter;
SELECT region, SUM(amount) AS s FROM regionSales r GROUP BY ROLLUP(region) HAVING EXISTS (SELECT 1
  FROM regionSales s WHERE (s.region = r.region OR r.region IS NULL) AND s.region >= MAX(r.region))
ORDER BY region;
SELECT region, SUM(amount) AS revenue FROM regionSalesPq r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount > 90 AND EXISTS (SELECT 1
  FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2')) ORDER BY region;
SELECT region, SUM(amount) AS revenue FROM regionSalesPq r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.amount >= MAX(r.amount) AND EXISTS (SELECT 1
  FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2')) ORDER BY region;
SELECT region, SUM(amount) AS revenue FROM regionSalesPq r GROUP BY ROLLUP(region)
HAVING EXISTS (SELECT 1 FROM regionSalesPq s WHERE s.region = r.region AND EXISTS (SELECT 1
  FROM regionSalesPq u WHERE u.region = s.region AND u.quarter = 'q2')) ORDER BY region;
SELECT SUM(amount) AS revenue, revenue * 2 AS doubled FROM regionSales GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
SELECT SUM(amount) AS revenue, revenue * 2 AS doubled FROM regionSales GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();
SELECT plus_one(SUM(amount)) AS revenue FROM regionSales GROUP BY GROUPING SETS (())
HAVING GROUPING_ID() = 0L;
SELECT plus_one(SUM(amount)) AS revenue FROM regionSales GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();
SELECT explode(array(SUM(amount))) AS revenue FROM regionSales GROUP BY GROUPING SETS (())
ORDER BY GROUPING_ID();
RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;

-- Clean up temporary views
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
