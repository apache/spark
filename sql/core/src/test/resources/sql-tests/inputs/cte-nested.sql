-- CTE in CTE definition
WITH t as (
  WITH t2 AS (SELECT 1)
  SELECT * FROM t2
)
SELECT * FROM t;

-- CTE in subquery
SELECT max(c) FROM (
  WITH t(c) AS (SELECT 1)
  SELECT * FROM t
);

-- CTE in subquery expression
SELECT (
  WITH t AS (SELECT 1)
  SELECT * FROM t
);

-- un-referenced CTE in subquery expression: outer reference in CTE relation
SELECT (
  WITH unreferenced AS (SELECT id)
  SELECT 1
) FROM range(1);

-- un-referenced CTE in subquery expression: outer reference in CTE main query
SELECT (
  WITH unreferenced AS (SELECT 1)
  SELECT id
) FROM range(1);

-- un-referenced CTE in subquery expression: references a correlated CTE on the right side of a
-- left join
SELECT (
  WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id),
  unreferenced AS (SELECT * FROM VALUES (0), (1) AS l(id) LEFT JOIN correlated ON l.id = correlated.id)
  SELECT 1
) FROM VALUES (0) AS o(id);

-- un-referenced CTE in subquery expression: references a correlated CTE on the right side of a
-- left join, which the CTE main query also references
SELECT (
  WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id),
  unreferenced AS (SELECT * FROM VALUES (0), (1) AS l(id) LEFT JOIN correlated ON l.id = correlated.id)
  SELECT count(*) FROM correlated
) FROM VALUES (0) AS o(id);

-- un-referenced CTE in EXISTS subquery: references a correlated CTE in a full outer join
SELECT * FROM VALUES (0) AS o(id) WHERE EXISTS (
  WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id),
  unreferenced AS (SELECT * FROM VALUES (0), (1) AS l(id) FULL OUTER JOIN correlated ON l.id = correlated.id)
  SELECT 1
);

-- un-referenced CTE in EXISTS subquery: references a correlated CTE in a full outer join, which
-- the CTE main query also references
SELECT * FROM VALUES (0) AS o(id) WHERE EXISTS (
  WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id),
  unreferenced AS (SELECT * FROM VALUES (0), (1) AS l(id) FULL OUTER JOIN correlated ON l.id = correlated.id)
  SELECT * FROM correlated
);

-- The fixed-point analyzer keeps an un-referenced CTE with its original body, so it validates a
-- subquery in that body without inlining the subquery's own CTEs. The single-pass resolver
-- doesn't know yet whether the CTE is referenced when it validates such a subquery, so these
-- cases run with the fixed-point analyzer only.
set spark.sql.analyzer.singlePassResolver.enabledTentatively = false;
set spark.sql.analyzer.singlePassResolver.dualRunWithLegacy = false;

-- un-referenced CTE of the main query: holds a scalar subquery whose own correlated CTE is on the
-- right side of a left join
WITH unreferenced AS (
  SELECT (
    WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id)
    SELECT count(*) FROM VALUES (0), (1) AS l(id) LEFT JOIN correlated ON l.id = correlated.id
  ) FROM VALUES (0) AS o(id)
)
SELECT 1;

-- un-referenced CTE of the main query, read only by another un-referenced CTE: holds a scalar
-- subquery whose own correlated CTE is on the right side of a left join
WITH unreferenced AS (
  SELECT (
    WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id)
    SELECT count(*) FROM VALUES (0), (1) AS l(id) LEFT JOIN correlated ON l.id = correlated.id
  ) FROM VALUES (0) AS o(id)
),
other_unreferenced AS (SELECT * FROM unreferenced)
SELECT 1;

-- un-referenced CTE of the main query: holds an EXISTS subquery, nested in another subquery,
-- whose own correlated CTE is in a full outer join
WITH unreferenced AS (
  SELECT * FROM VALUES (0) AS o(id) WHERE EXISTS (
    SELECT * FROM VALUES (0) AS m(id) WHERE EXISTS (
      WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = m.id)
      SELECT 1 FROM VALUES (0), (1) AS l(id) FULL OUTER JOIN correlated ON l.id = correlated.id
    )
  )
)
SELECT 1;

-- a view whose text has an un-referenced CTE that holds such a subquery
CREATE OR REPLACE VIEW unreferenced_cte_view AS
WITH unreferenced AS (
  SELECT (
    WITH correlated AS (SELECT * FROM VALUES (0), (1) AS r(id) WHERE r.id = o.id)
    SELECT count(*) FROM VALUES (0), (1) AS l(id) LEFT JOIN correlated ON l.id = correlated.id
  ) FROM VALUES (0) AS o(id)
)
SELECT 1 AS one;

SELECT * FROM unreferenced_cte_view;

DROP VIEW unreferenced_cte_view;

reset spark.sql.analyzer.singlePassResolver.dualRunWithLegacy;
reset spark.sql.analyzer.singlePassResolver.enabledTentatively;

-- Make sure CTE in subquery is scoped to that subquery rather than global
-- the 2nd half of the union should fail because the cte is scoped to the first half
SELECT * FROM
  (
   WITH cte AS (SELECT * FROM range(10))
   SELECT * FROM cte WHERE id = 8
  ) a
UNION
SELECT * FROM cte;

-- CTE in CTE definition shadows outer
WITH
  t AS (SELECT 1),
  t2 AS (
    WITH t AS (SELECT 2)
    SELECT * FROM t
  )
SELECT * FROM t2;

-- CTE in CTE definition shadows outer 2
WITH
  t(c) AS (SELECT 1),
  t2 AS (
    SELECT (
      SELECT max(c) FROM (
        WITH t(c) AS (SELECT 2)
        SELECT * FROM t
      )
    )
  )
SELECT * FROM t2;

-- CTE in CTE definition shadows outer 3
WITH
  t AS (SELECT 1),
  t2 AS (
    WITH t AS (SELECT 2),
    t2 AS (
      WITH t AS (SELECT 3)
      SELECT * FROM t
    )
    SELECT * FROM t2
  )
SELECT * FROM t2;

-- CTE in subquery shadows outer
WITH t(c) AS (SELECT 1)
SELECT max(c) FROM (
  WITH t(c) AS (SELECT 2)
  SELECT * FROM t
);

-- CTE in subquery shadows outer 2
WITH t(c) AS (SELECT 1)
SELECT sum(c) FROM (
  SELECT max(c) AS c FROM (
    WITH t(c) AS (SELECT 2)
    SELECT * FROM t
  )
);

-- CTE in subquery shadows outer 3
WITH t(c) AS (SELECT 1)
SELECT sum(c) FROM (
  WITH t(c) AS (SELECT 2)
  SELECT max(c) AS c FROM (
    WITH t(c) AS (SELECT 3)
    SELECT * FROM t
  )
);

-- CTE in subquery expression shadows outer
WITH t AS (SELECT 1)
SELECT (
  WITH t AS (SELECT 2)
  SELECT * FROM t
);

-- CTE in subquery expression shadows outer 2
WITH t AS (SELECT 1)
SELECT (
  SELECT (
    WITH t AS (SELECT 2)
    SELECT * FROM t
  )
);

-- CTE in subquery expression shadows outer 3
WITH t AS (SELECT 1)
SELECT (
  WITH t AS (SELECT 2)
  SELECT (
    WITH t AS (SELECT 3)
    SELECT * FROM t
  )
);

-- CTE in subquery expression shadows outer 4
WITH t(c) AS (SELECT 1)
SELECT * FROM t
WHERE c IN (
  WITH t(c) AS (SELECT 2)
  SELECT * FROM t
);

-- forward name conflict is not a real conflict
WITH
  t AS (
    WITH t2 AS (SELECT 1)
    SELECT * FROM t2
  ),
  t2 AS (SELECT 2)
SELECT * FROM t;

-- case insensitive name conflicts: in other CTE relations
WITH
  abc AS (SELECT 1),
  t AS (
    WITH aBc AS (SELECT 2)
    SELECT * FROM aBC
  )
SELECT * FROM t;

-- case insensitive name conflicts: in subquery expressions
WITH abc AS (SELECT 1)
SELECT (
  WITH aBc AS (SELECT 2)
  SELECT * FROM aBC
);

-- SPARK-38404: CTE in CTE definition references outer
WITH
  t1 AS (SELECT 1),
  t2 AS (
    WITH t3 AS (
      SELECT * FROM t1
    )
    SELECT * FROM t3
  )
SELECT * FROM t2;

-- CTE nested in CTE main body FROM clause references outer CTE def
WITH cte_outer AS (
  SELECT 1
)
SELECT * FROM (
  WITH cte_inner AS (
    SELECT * FROM cte_outer
  )
  SELECT * FROM cte_inner
);

-- CTE double nested in CTE main body FROM clause references outer CTE def
WITH cte_outer AS (
  SELECT 1
)
SELECT * FROM (
  WITH cte_inner AS (
    SELECT * FROM (
      WITH cte_inner_inner AS (
        SELECT * FROM cte_outer
      )
      SELECT * FROM cte_inner_inner
    )
  )
  SELECT * FROM cte_inner
);

-- Invalid reference to invisible CTE def nested CTE def
WITH cte_outer AS (
  WITH cte_invisible_inner AS (
    SELECT 1
  )
  SELECT * FROM cte_invisible_inner
)
SELECT * FROM (
  WITH cte_inner AS (
    SELECT * FROM cte_invisible_inner
  )
  SELECT * FROM cte_inner
);

-- Invalid reference to invisible CTE def nested CTE def (in FROM)
WITH cte_outer AS (
  SELECT * FROM (
    WITH cte_invisible_inner AS (
      SELECT 1
    )
    SELECT * FROM cte_invisible_inner
  )
)
SELECT * FROM (
  WITH cte_inner AS (
    SELECT * FROM cte_invisible_inner
  )
  SELECT * FROM cte_inner
);