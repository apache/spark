-- COLUMNS(...) repeats its select item or WHERE conjunct for each matching column.

CREATE TEMPORARY VIEW sensors AS SELECT * FROM VALUES
  (1, 'a', 10.0D, 20.0D, CAST(NULL AS DOUBLE)),
  (2, 'a', 15.0D, 25.0D, 30.0D),
  (3, 'b', -5.0D, 35.0D, 40.0D)
AS sensors(id, site, temp_a, temp_b, temp_c);

-- A bare COLUMNS select item keeps the column names, like a star.
SELECT COLUMNS(*) FROM sensors;
SELECT COLUMNS(* EXCEPT (id, site)) FROM sensors;
SELECT COLUMNS(sensors.*) FROM sensors;
SELECT COLUMNS('temp_.*') FROM sensors;
SELECT COLUMNS(c -> c LIKE 'temp%' AND c != 'temp_c') FROM sensors;
SELECT COLUMNS(c -> startswith(c, 'temp_') OR c = 'id') FROM sensors;
SELECT COLUMNS(c -> left(c, 4) = 'temp' AND nvl(c, '') != 'temp_c') FROM sensors;
SELECT COLUMNS(c -> c = 'id' OR endswith(c, '_b')) FROM sensors;
SELECT COLUMNS(concat('temp_', '[ab]')) FROM sensors;
SELECT COLUMNS(s.*) FROM (SELECT named_struct('x', 1, 'y', 2) AS s);

-- A lambda selects a column only when it returns true, not NULL.
SELECT COLUMNS(c -> CASE WHEN c LIKE 'temp%' THEN true END) FROM sensors;

-- The regular expression matches the whole name, case insensitively unless caseSensitive is set.
SELECT COLUMNS('temp') FROM sensors;
SELECT COLUMNS('TEMP_.*') FROM sensors;
SET spark.sql.caseSensitive=true;
SELECT COLUMNS('TEMP_.*') FROM sensors;
SET spark.sql.caseSensitive=false;

-- An expression with COLUMNS is repeated for each matching column.
SELECT id, COLUMNS('temp_.*') * 2 FROM sensors;
SELECT id, round(COLUMNS(c -> c LIKE 'temp%') * 1.8 + 32, 1) FROM sensors;
SELECT concat_ws(',', COLUMNS(* EXCEPT (id))) FROM sensors;
SELECT COLUMNS(s.*) + 1 FROM (SELECT named_struct('x', 1, 'y', 2) AS s);

-- All COLUMNS in one expression match the same columns and expand together.
SELECT id, CASE WHEN COLUMNS('temp_.*') < 0 THEN 0 ELSE COLUMNS('temp_.*') END FROM sensors;
SELECT COLUMNS('temp_.*') - COLUMNS(c -> c LIKE 'temp_%') FROM sensors;

-- Aggregates.
SELECT max(COLUMNS('temp_.*')), min(COLUMNS('temp_.*')) FROM sensors;
SELECT count_if(COLUMNS(* EXCEPT (id)) IS NULL) FROM sensors;
SELECT site, avg(COLUMNS('temp_.*')) FROM sensors GROUP BY site ORDER BY site;
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY ALL ORDER BY site;
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY ROLLUP(site) ORDER BY site;
SELECT id, sum(COLUMNS('temp_[ab]')) OVER (PARTITION BY site) FROM sensors ORDER BY id;

-- In WHERE, a conjunct with COLUMNS must hold for every matching column.
SELECT * FROM sensors WHERE COLUMNS('temp_.*') IS NOT NULL;
SELECT id FROM sensors WHERE id > 1 AND COLUMNS('temp_.*') > 0;
SELECT * FROM sensors WHERE id > 1 AND COLUMNS(c -> c LIKE 'temp%') > 0;
SELECT id FROM sensors WHERE COLUMNS(concat('temp_', '[ab]')) > 0 ORDER BY id;
SELECT id FROM sensors WHERE COLUMNS('temp_.*') > 0 OR id = 1 ORDER BY id;

-- Joins, subqueries, CTEs and pipe syntax.
SELECT COLUMNS(t2.*) FROM sensors t1 JOIN (SELECT id AS k, site AS v FROM sensors) t2
  ON t1.id = t2.k ORDER BY k;
SELECT id, (SELECT max(COLUMNS('temp_a')) FROM sensors) AS m FROM sensors ORDER BY id;
WITH t AS (SELECT id, temp_a, temp_b FROM sensors) SELECT max(COLUMNS('temp_.*')) FROM t;
FROM sensors |> SELECT COLUMNS('temp_[ab]') |> WHERE COLUMNS(*) > 0;
FROM sensors |> AGGREGATE max(COLUMNS('temp_.*')) GROUP BY site |> ORDER BY site;
FROM sensors |> AGGREGATE max(COLUMNS('temp_.*')) GROUP BY 2 |> ORDER BY site;

-- COLUMNS matches the input columns, not the columns a generator or time window adds.
CREATE TEMPORARY VIEW events AS SELECT * FROM VALUES
  (1, TIMESTAMP '2026-01-01 00:10:00', 5),
  (2, TIMESTAMP '2026-01-01 00:20:00', 7),
  (3, TIMESTAMP '2026-01-01 01:30:00', 9)
AS events(id, ts, v);
SELECT COLUMNS(c -> startswith(c, 'temp_')), explode(array(1, 2)) AS temp_x FROM sensors;
SELECT COLUMNS(c -> c != 'id'), window(ts, '1 hour') FROM events ORDER BY ts;
SELECT COLUMNS(*), window(ts, '1 hour') FROM (SELECT * FROM events) ORDER BY ts;
SELECT session_window(ts, '30 minutes'), count(COLUMNS(c -> c != 'id')) FROM events
  GROUP BY session_window(ts, '30 minutes') ORDER BY 1;

-- A quoted or qualified name, or another argument list, calls a function named columns.
SELECT `columns`('a') FROM sensors;
SELECT columns(id, site) FROM sensors;
SELECT columns FROM VALUES (1) AS t(columns);
SET spark.sql.parser.columnsExpression.enabled=false;
SELECT COLUMNS('temp_.*') FROM sensors;
SET spark.sql.parser.columnsExpression.enabled=true;

-- Errors.
SELECT max(COLUMNS('temp_.*')) AS m FROM sensors;
SELECT COLUMNS('temp_a') + COLUMNS('temp_b') FROM sensors;
SELECT COLUMNS('temp_a') + COLUMNS('temp_.*') FROM sensors;
SELECT COLUMNS('temp_.*') + COLUMNS('temp_a') FROM sensors;
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY 1;
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY ROLLUP(1);
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY CUBE(1);
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY GROUPING SETS ((1));
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY 1 WITH ROLLUP;
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY 0;
SELECT site, max(COLUMNS('temp_.*')) FROM sensors GROUP BY 5;
SELECT COLUMNS(1) FROM sensors;
SELECT COLUMNS(NULL) FROM sensors;
SELECT COLUMNS(site) FROM sensors;
SELECT COLUMNS((a, b) -> a = b) FROM sensors;
SELECT COLUMNS(COLUMNS(*)) FROM sensors;
SELECT COLUMNS(c -> length(c)) FROM sensors;
SELECT COLUMNS(c -> c = site) FROM sensors;
SELECT COLUMNS(c -> rand() > 0.5) FROM sensors;
SELECT COLUMNS(c -> c = nope) FROM sensors;
SELECT COLUMNS(c -> c = current_user()) FROM sensors;
SELECT COLUMNS(c -> startswith(c, current_schema())) FROM sensors;
SELECT id, (SELECT max(COLUMNS(c -> c = s1.site)) FROM sensors s2) FROM sensors s1;
SELECT COLUMNS('temp_[') FROM sensors;
SELECT COLUMNS('nope.*') FROM sensors;
SELECT * FROM sensors WHERE COLUMNS('nope.*') IS NULL;
SELECT COLUMNS(nope.*) FROM sensors;
SELECT * FROM sensors ORDER BY COLUMNS('temp_.*');
SELECT max(temp_a) FROM sensors GROUP BY COLUMNS('site');
SELECT site FROM sensors GROUP BY site HAVING max(COLUMNS('temp_.*')) > 0;
SELECT * FROM sensors t1 JOIN sensors t2 ON COLUMNS('id') = t2.id;
