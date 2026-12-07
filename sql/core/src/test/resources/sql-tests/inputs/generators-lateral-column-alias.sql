-- Lateral column aliases around a generator, including analysis errors and evaluation order.

CREATE VIEW t1(id, arr) AS SELECT * FROM VALUES (1, array(10, 20)), (2, array(30));

-- generator output referenced by a later item, over a relation
SELECT id, explode(arr) AS col, col + id AS col2 FROM t1;

-- multi-alias generator output referenced by a later item
SELECT posexplode(array('a', 'b')) AS (pos, val), concat(val, pos) AS label;

-- outer generator output referenced by a later item
SELECT explode_outer(array()) AS col, col IS NULL AS col_is_null;

-- chained generators, the second generator reads the output of the first
SELECT explode(array(array(1, 2), array(3))) AS a, explode(a) AS b;

-- chained generators with multi-column outputs
SELECT posexplode(array(array(1, 2), array(3))) AS (p, a), posexplode(a) AS (q, b);

-- chained outer generators, the first one produces a NULL array
SELECT explode_outer(array(array(1, 2), CAST(NULL AS ARRAY<INT>))) AS a, explode_outer(a) AS b;

-- two generators with the same output name and no reference to it
SELECT explode(array(1)) AS a, explode(array(2)) AS a;

-- two generators with the same output name in a multi-column output, reference to a unique name
SELECT posexplode(array(1)) AS (p, v), posexplode(array(2)) AS (p, w), v + w AS s;

-- lateral alias on a generator output next to a window expression
SELECT explode(array(1, 2, 3)) AS col, col + 1 AS col2, count(*) OVER () AS cnt;

-- generator output used inside a window expression
SELECT explode(array(1, 2, 3)) AS col, sum(col) OVER () AS total;

-- lateral alias chain through a generator output
SELECT explode(array(1, 2, 3)) AS col, col + 1 AS a, a + 1 AS b;

-- unaliased expressions over generator outputs get the same column names as in fixed-point
SELECT posexplode(array(1, 2)) AS (pos, val), val + 1, pos * 10;

-- lateral alias as generator input over a relation
SELECT id, array_append(arr, id) AS arr2, explode(arr2) AS col FROM t1;

-- lateral alias feeding a generator whose output feeds a later alias
SELECT 1 AS a, explode(array(a, 2)) AS col, col + a AS col2;

-- unrelated lateral alias next to a generator
SELECT 1 AS a, a + 1 AS b, explode(array(1, 2)) AS c;

-- unrelated lateral alias next to a generator over hidden USING join output
SELECT 1 AS a, explode(array(t1.c1, t2.c1)) AS x, a + 1 AS b
FROM VALUES (1), (2) AS t1(c1) FULL OUTER JOIN VALUES (2), (3) AS t2(c1) USING (c1);

-- single-column generator output with the name of another alias
SELECT 1 AS a, explode(array(2)) AS a, a + 1 AS b;

-- ambiguous generator output names
SELECT posexplode(array(1, 2)) AS (x, x), x + 1 AS y;

-- two generators with the same output name, reference to that name
SELECT explode(array(1)) AS a, explode(array(2)) AS a, a + 1 AS b;

-- two generators at the same level, both read a lateral alias
SELECT 1 AS a, explode(array(a, 2)) AS x, explode(array(a, 3)) AS y;

-- generator at the third dependency level
SELECT 1 AS a, a + 1 AS b, explode(array(a, b)) AS c;

-- non-deterministic lateral alias next to a generator
SELECT count(DISTINCT r) AS distinct_values
FROM (SELECT rand() AS r, r + 1 AS s, explode(array(1, 2)) AS c);

-- raising lateral alias next to a generator that returns no rows
SET spark.sql.ansi.enabled=true;
SELECT CAST(s AS INT) AS a, a + 1 AS b, explode(CAST(array() AS ARRAY<INT>)) AS c
FROM VALUES ('x') AS t(s);
RESET spark.sql.ansi.enabled;

DROP VIEW t1;
