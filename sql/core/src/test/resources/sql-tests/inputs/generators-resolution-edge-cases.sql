-- nested generator should fail
SELECT explode(explode(array(array(1, 2, 3))));

-- not top level generator should fail
SELECT 1 + explode(array(1, 2, 3));

-- multiple generators should work
SELECT explode(array(0, 1, 2)), explode(array(10, 20));

-- multiple generators' order is not fixed and depends on rule ordering
SELECT explode(array(sin(0), 1, 2)), explode(array(10, 20));

-- multiple generators in aggregate should fail
SELECT explode(array(1, 2)), explode(array(3, 4)), count(*);

-- multiple generators in project with multi-alias should work
SELECT explode(array(1, 2)) AS a, posexplode(array('x', 'y', 'z')) AS (pos, b);

-- generator with aggregate function as argument should work
SELECT explode(collect_list(id)) AS val FROM range(5);

-- generator with aggregate function and other aggregates should work
SELECT explode(collect_list(id)) AS val, count(*) AS cnt FROM range(3);

-- GROUP BY generator alias should fail
SELECT id, explode(array(1, 2, 3)) AS array_element
FROM (VALUES (1), (2)) AS t(id)
GROUP BY id, array_element;

-- posexplode_outer with null arrays via CASE WHEN should work
SELECT id, posexplode_outer(CASE WHEN id = 1 THEN array('a', 'b') ELSE null END) AS (pos, val)
FROM range(3);

-- generator in CTE with union
WITH cte AS (SELECT explode(array(1, 2, 3)) AS col)
SELECT * FROM cte
UNION ALL
SELECT * FROM cte;

-- generator in CTE with join
WITH cte AS (SELECT explode(array(1, 2)) AS col)
SELECT t1.col, t2.col FROM cte t1 JOIN cte t2 ON t1.col = t2.col;

-- generator with subquery
SELECT * FROM (SELECT explode(array(1, 2, 3)) AS val) t WHERE val > 1;

-- nested subqueries with generators
SELECT *
FROM (SELECT * FROM (SELECT explode(array(1, 2, 3, 4, 5)) AS val) WHERE val > 1)
WHERE val < 5;

-- generator with GROUP BY ALL should respect generators arguments
SELECT explode(arr) AS package
FROM (VALUES(array('a', 'b'))) AS t(arr)
GROUP BY ALL;

-- generator with GROUP BY ALL should skip generators arguments with aggregate function
SELECT explode(collect_list(a)) AS val
FROM (VALUES ('a'), ('b')) AS t(a)
GROUP BY ALL;

-- generator with GROUP BY ALL should use only non-aggregate arguments for grouping
SELECT stack(2, id + 10L, count(val))
FROM (VALUES (1,'a'), (1,'b'), (2, 'c')) AS t(id, val)
GROUP BY ALL;

-- generator with GROUP BY ordinal should count generators arguments
SELECT id, explode(arr)
FROM (VALUES(42, array('a', 'b', 'c'))) AS t(id, arr)
GROUP BY id, 2;

-- generator's generated aliases should be visible for ordinals
SELECT stack(2, 'first', count(*), arr,
             'second', 0L, array('1', '2', '3')) AS (x1, x2, x3), id
FROM (VALUES (1, array('a', 'b'))) AS t(id, arr)
GROUP BY 2, 3;

-- generator's generated aliases should be visible in GROUP BY.
SELECT stack(2, 'first', count(*), arr,
             'second', 0L, array('1', '2', '3')) AS (x1, x2, x3), id
FROM (VALUES (1, array('a', 'b'))) AS t(id, arr)
GROUP BY _gen_input_3, id;

-- generator's generated aliases should not be visible in HAVING.
SELECT stack(2, 'first', count(*), arr,
             'second', 0L, array('1', '2', '3')) AS (x1, x2, x3), id
FROM (VALUES (1, array('a', 'b'))) AS t(id, arr)
GROUP BY _gen_input_3, id
HAVING size (_gen_input_3) > 0;

-- generator should be able to reference columns from hidden output
SELECT explode(array(t1.c1, t2.c1)) AS x1
FROM (VALUES (1), (2)) AS t1(c1)
         FULL OUTER JOIN (VALUES (2), (3)) AS t2(c1)
                         USING (c1);

-- multiple generators should be able to reference columns from hidden output
SELECT explode(array(t1.c1, t2.c1)) AS x1, explode(array(t1.c1)) AS x2
FROM (VALUES (1), (2), (3)) AS t1(c1)
         FULL OUTER JOIN (VALUES (2), (3), (4)) AS t2(c1)
                         USING (c1);

-- generator with multi-alias and column references should work
SELECT id, posexplode(arr) AS (index, value), index, value
FROM (VALUES (42, array('a', 'b', 'c')), (42, array('t'))) AS t(id, arr);

-- generator with LCA in argument should work
SELECT array(1, 2, 3) as arr, explode(arr) as col;

-- generator with LCA in argument + aggregate should work
SELECT array(1, 2, 3) as arr, explode(arr) as col, count(*);

-- generator with LCA in argument + aggregate + LCA from generator output should fail
SELECT array(1, 2, 3) as arr, explode(arr) as col, count(*), col + 1 as col2;

-- generator output LCA + aggregate should fail
SELECT explode(array(1, 2, 3)) as col, col + 1 as col2, count(*);

-- generator with LCA in argument + generator output LCA should work
SELECT array(1, 2, 3) as arr, explode(arr) as col, col + 1 as col2;

-- generator with LCA in argument over a table should evaluate the alias once per input row
SELECT id, array(id, id * 10) AS arr, explode(arr) AS col
FROM VALUES (1), (2) AS t(id);

-- posexplode with LCA in argument and multi-alias should work
SELECT split(s, ',') AS arr, posexplode(arr) AS (pos, val)
FROM VALUES ('a,b'), ('c') AS t(s);

-- explode_outer with LCA in argument should work
SELECT id, CASE WHEN id = 1 THEN array(10, 20) END AS arr, explode_outer(arr) AS col
FROM VALUES (1), (2) AS t(id);

-- inline with a struct field of an LCA in argument should work
SELECT from_json('{"items":[{"k":1},{"k":2}]}', 'items ARRAY<STRUCT<k: INT>>') AS j,
       inline(j.items);

-- json_tuple with LCA in argument should work
SELECT '{"a":1,"b":2}' AS js, json_tuple(js, 'a', 'b');

-- stack with LCA in argument should work
SELECT 'x' AS a, stack(2, a, upper(a)) AS s;

-- generator with chained LCA in argument should work
SELECT 1 AS a, a + 1 AS b, explode(array(a, b)) AS col;

-- generator with an LCA in argument that reads another LCA should work
SELECT 1 AS a, a + 1 AS b, explode(array(b)) AS col;

-- generator with LCA in argument and another LCA in the SELECT list should work
SELECT 1 AS a, 2 AS b, explode(array(a)) AS x, b + 1 AS c;

-- reference to an LCA that a generator reads, before the LCA, should fail
SELECT a AS z, 1 AS a, explode(array(a)) AS col;

-- reference to an LCA that a generator reads, after the generator, should work
SELECT 1 AS a, explode(array(a)) AS col, a;

-- reference to an LCA that a generator reads, spelled differently, should keep its spelling
SELECT 1 AS A, explode(array(a)) AS col, a;

-- generator with LCA in argument and the same LCA after the generator should work
SELECT array(1, 2) AS arr, explode(arr) AS col, size(arr) AS n;

-- multiple generators with LCA in argument should work
SELECT array(1, 2) AS arr, explode(arr) AS x, explode(array(size(arr))) AS y;

-- generator with LCA in argument in a subquery should work
SELECT * FROM (SELECT array(1, 2) AS arr, explode(arr) AS col) WHERE col > 1;

-- generator with LCA and an outer reference in argument in a LATERAL subquery should work
SELECT * FROM VALUES (1), (2) AS t(c),
LATERAL (SELECT 10 AS k, explode(array(k, t.c)) AS x);

-- generator with LCA in argument in pipe SELECT should work
VALUES (1), (2) tab(id)
|> SELECT array(id, id * 10) AS arr, explode(arr) AS col;

-- generator with LCA in argument in pipe EXTEND should work
VALUES (1), (2) tab(id)
|> EXTEND array(id, id * 10) AS arr, explode(arr) AS col;

-- generator with LCA on a window function in argument should evaluate the window first
SELECT id, count(*) OVER () AS cnt, explode(array(cnt)) AS col
FROM VALUES (1), (2) AS t(id);

-- generator with LCA on a window function in argument and another generator should fail
SELECT id, count(*) OVER () AS cnt, explode(array(cnt)) AS col, explode(array(1, 2)) AS x
FROM VALUES (1), (2) AS t(id);

-- generator with LCA on a window function in argument after another generator should fail
SELECT id, count(*) OVER () AS cnt, explode(array(1, 2)) AS x, explode(array(cnt)) AS col
FROM VALUES (1), (2) AS t(id);

-- generator with LCAs on window functions in argument and another generator should fail
SELECT count(*) OVER () AS c, sum(id) OVER () AS s, explode(array(s, c)) AS x,
       explode(array(1, 2)) AS y
FROM VALUES (1), (2) AS t(id);

-- generator with LCA on a window function in argument over a generator in FROM should work
SELECT count(*) OVER () AS cnt, explode(array(cnt)) AS col
FROM explode(array(1, 2));

-- generator with LCA on a window function in argument after another generator that reads a
-- hidden column should fail
SELECT count(*) OVER () AS cnt, explode(array(t1.c1, t2.c1)) AS x, explode(array(cnt)) AS col
FROM (VALUES (1), (2)) AS t1(c1)
FULL OUTER JOIN (VALUES (2), (3)) AS t2(c1)
USING (c1);

-- QUALIFY on an LCA on a window function in argument of a generator should work
SELECT id, count(*) OVER () AS cnt, explode(array(cnt)) AS col
FROM VALUES (1), (2) AS t(id)
QUALIFY cnt > 1;

-- generator with LCA on an aggregate function in argument should work
SELECT count(*) AS cnt, explode(array(cnt, cnt + 1)) AS col
FROM VALUES (1), (2) AS t(id);

-- generator with LCA in argument should be able to reference columns from hidden output
SELECT t1.c1 AS a, explode(array(a, t2.c1)) AS x
FROM (VALUES (1), (2)) AS t1(c1)
FULL OUTER JOIN (VALUES (2), (3)) AS t2(c1)
USING (c1);

-- generator output LCA should work
SELECT explode(array(1, 2, 3)) as col, col + 1 as col2;

-- generator with window function resolves in order Generator -> Window
SELECT explode(array(1, 2, 3)) as col, count(*) OVER ();

-- generator with window function and aggregate together resolves in order Aggregate -> Window -> Generator
SELECT explode(array(1, 2, 3)), count(*) OVER (), count(*);

-- QUALIFY on a window function with a generator and an aggregate should work
SELECT explode(array(1, 2, 3)) AS col, count(*) OVER () AS cnt, count(*) AS n
QUALIFY cnt > 0;

-- generator LCA left-to-right should work
SELECT explode(array(array(0), array(1), array(2))) as arr, explode(arr) as col;

-- generator LCA right-to-left should work
SELECT explode(arr) as col, explode(array(array(0), array(1), array(2))) as arr;

-- generator output LCA right-to-left should fail (reference before definition)
SELECT col + 1 as col2, explode(array(1, 2, 3)) as col;

-- multi-alias on non-generator expression should fail
SELECT 1 AS (pos, val);

-- generator in ORDER BY should fail
SELECT * FROM VALUES (1) ORDER BY explode(array(1, 2, 3));

-- generator in WHERE should fail
SELECT * FROM VALUES (array(1, 2, 3)) t(arr) WHERE explode(arr) == 2;

-- generator with GROUP BY ALL and HAVING should work
SELECT explode(packages) AS package
FROM (VALUES(array('a', 'b'))) AS t(packages)
GROUP BY ALL
HAVING package IN ('a');

-- generator with aggregate function and GROUP BY ALL and HAVING should work
SELECT explode(collect_list(a)) AS package
FROM (VALUES ('a'), ('b')) AS t(a)
GROUP BY ALL
HAVING package IN ('a');

-- stack with mixed aggregate and non-aggregate children should fail without GROUP BY
SELECT stack(2, id * 10L, count(val))
FROM (VALUES (1,'a'), (1,'b'), (2, 'c')) AS t(id, val);

-- three generators with full outer join, one with constant array
SELECT
  explode(array(1)) AS x1,
  explode(array(t1.c1, t2.c1)) AS x2,
  explode(array(t2.c1)) AS x3
FROM (VALUES (1), (2)) AS t1(c1)
FULL OUTER JOIN (VALUES (2), (3)) AS t2(c1)
USING (c1);

-- three generators with full outer join, all using hidden attributes
SELECT
  explode(array(t1.c1)) AS x1,
  explode(array(t1.c1, t2.c1)) AS x2,
  explode(array(t2.c1)) AS x3
FROM (VALUES (1), (2)) AS t1(c1)
FULL OUTER JOIN (VALUES (2), (3)) AS t2(c1)
USING (c1);

-- explode with LCA reference to another generator alias
SELECT explode(array(t1.c1, t2.c1)) AS x1, explode(array(x1, t1.c1)) AS x2
FROM (VALUES (1), (2), (3)) AS t1(c1)
FULL OUTER JOIN (VALUES (2), (3), (4)) AS t2(c1)
USING (c1);

-- LCA and generator output share the same alias name: LCA defined first
SELECT 1 as a, explode(array(1, 2, 3)) as a, a * 10;

-- LCA and generator output share the same alias name: LCA defined first with aggregate
SELECT 1 as a, explode(array(1, 2, 3)) as a, a * 10, count(*);

-- LCA and generator output share the same alias name: generator defined first
SELECT explode(array(1, 2, 3)) as a, 1 as a, a * 10;

-- LCA and generator output share the same alias name: generator defined first with aggregate
SELECT explode(array(1, 2, 3)) as a, 1 as a, a * 10, count(*);

-- LCA and generator output share the same alias name with multi-alias
SELECT 1 as pos, posexplode(array('x', 'y')) as (pos, val), pos * 10;

-- LCA and generator output share the same alias name with multi-alias and aggregate
SELECT 1 as pos, posexplode(array('x', 'y')) as (pos, val), pos * 10, count(*);

-- generator's output alias does not shadow table column
SELECT explode(array(10, 20)) as col, col FROM (VALUES (42)) AS t(col);

-- generator's output alias does not shadow table column with aggregate
SELECT explode(array(10, 20)) as col, col, count(*) FROM (VALUES (42)) AS t(col) GROUP BY col;

-- generator's multi-alias does not shadow table column
SELECT posexplode(array('x', 'y')) as (pos, val), pos, val FROM (VALUES (42)) AS t(pos);

-- generator's multi-alias does not shadow table column with aggregate
SELECT posexplode(array('x', 'y')) as (pos, val), pos, val, count(*) FROM (VALUES (42)) AS t(pos) GROUP BY pos;

-- HAVING on a grouping key should be evaluated before a window function with a generator
SELECT explode(array(a)) AS col, count(*) OVER () AS cnt, a
FROM VALUES (1), (2), (3), (NULL) AS t(a)
GROUP BY a
HAVING a IS NOT NULL;

-- HAVING on an aggregate should be evaluated before a window function with a generator
SELECT explode(array(a)) AS col,
       count(*) OVER () AS group_count,
       count(*) AS row_count
FROM VALUES (1), (1), (2), (3), (3) AS t(a)
GROUP BY a
HAVING row_count > 1;

-- HAVING should be evaluated before multiple window functions with a generator
SELECT explode(array(a)) AS col,
       count(*) OVER () AS cnt,
       count(*) OVER (
         ORDER BY a
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
       ) AS ordered_cnt,
       a
FROM VALUES (1), (2), (3), (NULL) AS t(a)
GROUP BY a
HAVING a IS NOT NULL;
