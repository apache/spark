-- Tests for array_agg / collect_list with WITHIN GROUP (ORDER BY ...)

CREATE TEMPORARY VIEW clicks AS SELECT * FROM VALUES
  (1, 3, 'c'), (1, 1, 'a'), (1, 2, 'b'), (2, 2, 'y'), (2, 1, 'x'), (2, 3, NULL)
  AS clicks(user_id, ts, page);

CREATE TEMPORARY VIEW nulls_t AS SELECT * FROM VALUES
  (1, 'a'), (NULL, 'b'), (2, 'c'), (NULL, NULL)
  AS nulls_t(k, v);

-- Order by another column
SELECT user_id, array_agg(page) WITHIN GROUP (ORDER BY ts) FROM clicks GROUP BY user_id ORDER BY user_id;
SELECT user_id, collect_list(page) WITHIN GROUP (ORDER BY ts DESC) FROM clicks GROUP BY user_id ORDER BY user_id;

-- Order by the collected value itself
SELECT array_agg(ts) WITHIN GROUP (ORDER BY ts DESC) FROM clicks;
SELECT array_agg(page) WITHIN GROUP (ORDER BY page) FROM clicks;

-- Order by several keys and by expressions
SELECT array_agg(page) WITHIN GROUP (ORDER BY user_id DESC, ts) FROM clicks;
SELECT array_agg(page) WITHIN GROUP (ORDER BY -ts, user_id) FROM clicks;
SELECT array_agg(ts * 10) WITHIN GROUP (ORDER BY ts * 10 DESC) FROM clicks WHERE user_id = 1;

-- NULL values are skipped by default and kept with RESPECT NULLS
SELECT user_id, array_agg(page) WITHIN GROUP (ORDER BY ts) RESPECT NULLS FROM clicks GROUP BY user_id ORDER BY user_id;
SELECT array_agg(v) WITHIN GROUP (ORDER BY v) RESPECT NULLS FROM nulls_t;
SELECT array_agg(v) WITHIN GROUP (ORDER BY v NULLS LAST) RESPECT NULLS FROM nulls_t;
SELECT array_agg(v) WITHIN GROUP (ORDER BY v DESC) RESPECT NULLS FROM nulls_t;
SELECT array_agg(v) WITHIN GROUP (ORDER BY v DESC NULLS FIRST) RESPECT NULLS FROM nulls_t;

-- NULL order keys are placed by the null ordering
SELECT array_agg(v) WITHIN GROUP (ORDER BY k) FROM nulls_t;
SELECT array_agg(v) WITHIN GROUP (ORDER BY k NULLS LAST) FROM nulls_t;
SELECT array_agg(v) WITHIN GROUP (ORDER BY k DESC) FROM nulls_t;
SELECT array_agg(v) WITHIN GROUP (ORDER BY k DESC NULLS FIRST) FROM nulls_t;

-- DISTINCT, ordered by the collected value
SELECT array_agg(DISTINCT ts) WITHIN GROUP (ORDER BY ts) FROM clicks;
SELECT collect_list(DISTINCT ts) WITHIN GROUP (ORDER BY ts DESC) FROM clicks;
SELECT array_agg(DISTINCT a) WITHIN GROUP (ORDER BY a DESC NULLS LAST) RESPECT NULLS
  FROM VALUES (1), (2), (1), (3), (NULL), (2) AS t(a);

-- With FILTER, with other DISTINCT aggregates and on empty input
SELECT array_agg(page) WITHIN GROUP (ORDER BY ts) FILTER (WHERE user_id = 1) FROM clicks;
SELECT count(DISTINCT user_id), count(DISTINCT page), array_agg(page) WITHIN GROUP (ORDER BY ts DESC, user_id) FROM clicks;
SELECT count(DISTINCT user_id), array_agg(DISTINCT ts) WITHIN GROUP (ORDER BY ts DESC) FROM clicks;
SELECT array_agg(page) WITHIN GROUP (ORDER BY ts) FROM clicks WHERE ts > 10;

-- Two orderings of the same input are different aggregates
SELECT array_agg(page ORDER BY ts), array_agg(page ORDER BY ts DESC) FROM clicks WHERE user_id = 1;

-- In HAVING and ORDER BY
SELECT user_id FROM clicks GROUP BY user_id HAVING array_agg(page ORDER BY ts)[0] = 'a';
SELECT user_id FROM clicks GROUP BY user_id ORDER BY array_agg(page ORDER BY ts DESC)[0] DESC;

-- PIVOT
SELECT * FROM clicks PIVOT (array_agg(page) WITHIN GROUP (ORDER BY ts DESC) FOR user_id IN (1, 2));
SELECT * FROM (SELECT user_id, ts FROM clicks)
  PIVOT (array_agg(DISTINCT ts ORDER BY ts DESC) FOR user_id IN (1, 2));
SELECT * FROM clicks PIVOT (listagg(page, ',') WITHIN GROUP (ORDER BY ts) FOR user_id IN (1, 2));
SELECT * FROM clicks PIVOT (string_agg(page, ',' ORDER BY ts) FOR user_id IN (1, 2));
SELECT * FROM (SELECT user_id, page FROM clicks)
  PIVOT (listagg(DISTINCT page, ',') WITHIN GROUP (ORDER BY page DESC) FOR user_id IN (1, 2));
SELECT * FROM VALUES (1, 10), (2, 20), (1, 10) AS t(p, n)
  PIVOT (listagg(DISTINCT n, ',') WITHIN GROUP (ORDER BY n) FOR p IN (1, 2));
SELECT * FROM VALUES (1, 10), (2, 20), (1, 10) AS t(p, n)
  PIVOT (listagg(DISTINCT cast(n AS STRING), ',') WITHIN GROUP (ORDER BY n) FOR p IN (1, 2));

-- PIVOT with RESPECT NULLS collects only the NULLs of the rows of each pivot value
SELECT * FROM clicks
  PIVOT (array_agg(page) WITHIN GROUP (ORDER BY ts) RESPECT NULLS FOR user_id IN (1, 2));
SELECT * FROM clicks PIVOT (collect_list(page ORDER BY ts) RESPECT NULLS FOR user_id IN (1, 2));
SELECT * FROM (SELECT user_id, page FROM clicks)
  PIVOT (array_agg(page) WITHIN GROUP (ORDER BY page) RESPECT NULLS FOR user_id IN (1, 2));
SELECT * FROM (SELECT user_id, page FROM clicks)
  PIVOT (array_agg(DISTINCT page ORDER BY page) RESPECT NULLS FOR user_id IN (1, 2));
SELECT * FROM clicks
  PIVOT (array_agg(page ORDER BY ts) FILTER (WHERE ts > 1) RESPECT NULLS FOR user_id IN (1, 2));
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v) PIVOT (array_agg(v) RESPECT NULLS FOR k IN (1, 2));
-- So do collect_set with RESPECT NULLS and any_value, which respects NULLs by default
SELECT * FROM VALUES (1, 'a'), (1, NULL), (2, 'b') AS t(k, v)
  PIVOT (sort_array(collect_set(v) RESPECT NULLS) FOR k IN (1, 2));
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v) PIVOT (any_value(v) FOR k IN (1, 2));
SET spark.sql.legacy.pivot.keepNullsOfOtherPivotValues=true;
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v) PIVOT (array_agg(v) RESPECT NULLS FOR k IN (1, 2));
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v)
  PIVOT (array_agg(v ORDER BY v) RESPECT NULLS FOR k IN (1, 2));
SELECT * FROM VALUES (1, 'a'), (1, NULL), (2, 'b') AS t(k, v)
  PIVOT (sort_array(collect_set(v) RESPECT NULLS) FOR k IN (1, 2));
SET spark.sql.legacy.pivot.keepNullsOfOtherPivotValues=false;

-- IDENTIFIER clause as the function name
SELECT IDENTIFIER('array_agg')(page ORDER BY ts) FROM clicks WHERE user_id = 1;

-- Complex value and order key types
SELECT array_agg(named_struct('page', page, 'ts', ts)) WITHIN GROUP (ORDER BY ts DESC) FROM clicks WHERE user_id = 1;
SELECT array_agg(array(user_id, ts)) WITHIN GROUP (ORDER BY array(user_id, ts) DESC) FROM clicks;
SELECT array_agg(page) WITHIN GROUP (ORDER BY named_struct('t', ts, 'u', user_id)) FROM clicks;

-- Collations
SELECT array_agg(s) WITHIN GROUP (ORDER BY s), array_agg(s) WITHIN GROUP (ORDER BY collate(s, 'UTF8_LCASE'))
  FROM VALUES ('b'), ('C'), ('a') AS t(s);
SELECT array_agg(collate(s, 'UTF8_LCASE')) WITHIN GROUP (ORDER BY collate(s, 'UTF8_LCASE') DESC)
  FROM VALUES ('b'), ('C'), ('a') AS t(s);

-- Window function over a whole partition
SELECT user_id, ts, array_agg(page) WITHIN GROUP (ORDER BY ts) OVER (PARTITION BY user_id)
  FROM clicks ORDER BY user_id, ts;

-- ORDER BY in the argument list is a shorthand for WITHIN GROUP (ORDER BY ...)
SELECT user_id, array_agg(page ORDER BY ts DESC) FROM clicks GROUP BY user_id ORDER BY user_id;
SELECT collect_list(page ORDER BY user_id DESC, ts) RESPECT NULLS FROM clicks;
SELECT array_agg(DISTINCT ts ORDER BY ts DESC) FILTER (WHERE user_id = 1) FROM clicks;
SELECT user_id, ts, array_agg(page ORDER BY ts) OVER (PARTITION BY user_id)
  FROM clicks ORDER BY user_id, ts;

-- Error cases
SELECT array_agg(page) WITHIN GROUP (ORDER BY ts) OVER (ORDER BY ts) FROM clicks;
SELECT array_agg(page) WITHIN GROUP (ORDER BY ts) OVER (PARTITION BY user_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM clicks;
SELECT array_agg(DISTINCT page) WITHIN GROUP (ORDER BY ts) FROM clicks;
SELECT array_agg(DISTINCT ts) WITHIN GROUP (ORDER BY ts, user_id) FROM clicks;
SELECT array_agg(ts) WITHIN GROUP (ORDER BY map(ts, page)) FROM clicks;
SELECT collect_set(page) WITHIN GROUP (ORDER BY ts) FROM clicks;
SELECT array_agg(page ORDER BY ts) WITHIN GROUP (ORDER BY ts) FROM clicks;
SELECT array_agg(DISTINCT page ORDER BY ts) FROM clicks;
SELECT array_agg(page ORDER BY ts) OVER (ORDER BY ts) FROM clicks;
SELECT collect_set(page ORDER BY ts) FROM clicks;
SELECT sum(ts ORDER BY user_id) FROM clicks;
SELECT percentile_cont(0.5 ORDER BY ts) FROM clicks;
SELECT mode(ts ORDER BY ts) FROM clicks;
SELECT upper(page ORDER BY ts) FROM clicks;
SELECT IDENTIFIER('page' ORDER BY ts) FROM clicks;
SELECT IDENTIFIER('page') WITHIN GROUP (ORDER BY ts) FROM clicks;
SET spark.sql.legacy.identifierClause.ignoreWithinGroup=true;
SELECT IDENTIFIER('page') WITHIN GROUP (ORDER BY ts) FROM clicks;
SELECT IDENTIFIER('page' ORDER BY ts) FROM clicks;
SET spark.sql.legacy.identifierClause.ignoreWithinGroup=false;
