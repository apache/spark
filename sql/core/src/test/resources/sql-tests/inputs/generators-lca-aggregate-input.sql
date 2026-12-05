-- A lateral column alias used as a generator input in an aggregate SELECT list.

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
