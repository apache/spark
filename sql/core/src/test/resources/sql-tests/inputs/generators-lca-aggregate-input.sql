-- A lateral column alias used as a generator input in an aggregate SELECT list.

-- LCA as generator input, with an aggregate function
SELECT array(1, 2, 3) AS arr, explode(arr) AS col, count(*);

-- LCA over an aggregate alias as generator input, with GROUP BY
SELECT id, count(*) AS c, array(id, c) AS arr, explode(arr) AS col
FROM range(2) GROUP BY id;

-- LCA as generator input, with GROUP BY and a window function
SELECT id, array(id) AS arr, explode(arr) AS col, count(*), sum(count(*)) OVER () AS total
FROM range(2) GROUP BY id;

-- LCA as generator input with ROLLUP: MISSING_ATTRIBUTES in both analyzers (pinned)
SELECT id, array(id, id + 1) AS arr, explode(arr) AS col, count(*)
FROM range(2) GROUP BY ROLLUP(id);

-- A column of the relation is not shadowed by the generator alias
SELECT explode(array(1, 2)) AS a, a FROM VALUES (5) AS t(a);

-- Generator output with the same name as a lateral alias is ambiguous
SELECT 1 AS a, explode(array(1, 2, 3)) AS a, a * 10, count(*);

-- Multi-alias generator output does not make a lateral alias ambiguous
SELECT 1 AS pos, posexplode(array('x', 'y')) AS (pos, val), pos * 10, count(*);

-- A generator output read by another select item is not supported yet (pinned to the fixed-point
-- error)
SELECT explode(array(1, 2, 3)) AS col, col + 1 AS col2, count(*);

SELECT array(1, 2, 3) AS arr, explode(arr) AS col, count(*), col + 1 AS col2;
