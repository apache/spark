-- Lateral column aliases around a generator in a project list.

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

DROP VIEW t1;
