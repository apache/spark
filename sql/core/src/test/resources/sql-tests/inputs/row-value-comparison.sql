-- Comparisons and IS [NOT] NULL over row value constructors such as (a, b) follow ISO/IEC 9075-2
-- 8.2 and 8.8: rows compare field by field, so a NULL field makes the result NULL unless another
-- field decides it.

CREATE TABLE row_values (id INT, w INT, b INT) USING parquet;
INSERT INTO row_values VALUES (1, 1, NULL), (2, 1, 2), (3, NULL, 1), (4, 2, 0);

-- Each comparison operator over rows with NULL fields.
SELECT id FROM row_values WHERE (w, b) = (1, 2) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) == (1, 2) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) <> (1, 2) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) != (1, 2) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) < (1, 3) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) <= (1, 2) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) > (1, 1) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) >= (1, 2) ORDER BY id;
SELECT id FROM row_values WHERE NOT ((w, b) < (1, 3)) ORDER BY id;

-- An earlier field decides the result even when a later field is NULL.
SELECT id FROM row_values WHERE (w, b) < (2, 0) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) > (0, 5) ORDER BY id;

-- In a projection the result is NULL where a NULL field decides it.
SELECT id, (w, b) = (1, 2), (w, b) <> (1, 2), (w, b) < (1, 3), (w, b) >= (1, 3)
FROM row_values ORDER BY id;
SELECT (1, 2, NULL) < (1, 2, 3), (1, 2, NULL) < (1, 3, 0), (1, NULL, 3) = (1, 2, 3),
  (1, NULL, 3) = (1, 2, 4), (w + 1, b) = (2, 2) FROM row_values WHERE id = 2;

-- A comparison of constant rows is a constant.
SELECT round(1.234D, IF((1, 2) < (1, 3), 2, 1)), round(1.234D, IF((1, NULL) >= (1, 3), 2, 1));

-- A nondeterministic leading field is compared field by field too.
SELECT (rand(0) * 0, 1) < (0, CAST(NULL AS INT)), (rand(0) * 0, 1) < (1, CAST(NULL AS INT));
SELECT (rand(0), 1) < (1D, 100000000000000000000), (rand(0), 1) < (1L, 3L);

-- A join on row values does not match NULL keys.
SELECT l.id, r.id FROM row_values l JOIN row_values r ON (l.w, l.b) = (r.w, r.b) ORDER BY l.id;

-- A row value is NULL when every field is NULL and NOT NULL when no field is NULL.
SELECT (NULL, NULL) IS NULL, (1, NULL) IS NULL, (1, 2) IS NULL,
  (NULL, NULL) IS NOT NULL, (1, NULL) IS NOT NULL, (1, 2) IS NOT NULL;
SELECT NOT ((NULL, NULL) IS NULL), NOT ((1, NULL) IS NULL);
SELECT id FROM row_values WHERE (w, b) IS NOT NULL ORDER BY id;
SELECT id FROM VALUES (1, NULL, NULL), (2, 1, NULL), (3, 1, 2) AS v(id, w, b)
WHERE (w, b) IS NULL;

-- A query that groups by a row value as a whole compares and null-tests that row field by field,
-- reading the fields from the grouping expression, also in HAVING and ORDER BY and under ROLLUP
-- and GROUPING SETS. A column of the row on its own, or another row of the same columns, is not
-- grouped.
CREATE TEMPORARY VIEW row_value_groups AS
SELECT * FROM VALUES (1, 2), (1, CAST(NULL AS INT)) AS t(a, b);
SELECT (a, b), (a, b) = (1, 2), (a, b) <> (1, 2), (a, b) < (1, 3), (a, b) IS NULL,
  (a, b) IS NOT NULL, count(*)
FROM row_value_groups GROUP BY (a, b) ORDER BY 1;
SELECT struct(a, b), (a, b) = (1, 2), (1, 3) > (a, b), count(*)
FROM row_value_groups GROUP BY struct(a, b) ORDER BY 1;
SELECT (a, b) AS r, (a, b) = (1, 2), count(*) FROM row_value_groups GROUP BY r ORDER BY 1;
SELECT count(*) FROM row_value_groups GROUP BY (a, b) HAVING (a, b) <> (1, 2);
SELECT count(*) FROM row_value_groups GROUP BY (a, b) HAVING (a, b) IS NOT NULL;
SELECT (a, b) FROM row_value_groups GROUP BY (a, b) ORDER BY (a, b) < (1, 3), 1;
SELECT (a, b), (a, b) = (1, 2), (a, b) IS NULL, count(*)
FROM row_value_groups GROUP BY (a, b) WITH ROLLUP ORDER BY 1;
SELECT (a, b), (a, b) = (1, 2), (a, b) IS NULL, count(*)
FROM row_value_groups GROUP BY GROUPING SETS (((a, b))) ORDER BY 1;
-- HAVING under ROLLUP, CUBE and GROUPING SETS reads the grouped row too: every field of the
-- super-aggregate row, a constant one included, is NULL there. A column of the row that HAVING
-- also names on its own is not grouped, so it resolves to the SELECT alias of that name.
SELECT count(*) FROM row_value_groups GROUP BY (a, b) WITH ROLLUP HAVING (a, b) IS NULL;
SELECT count(*) FROM row_value_groups GROUP BY (a, b) WITH ROLLUP HAVING (a, b) = (1, 2);
SELECT count(*) FROM row_value_groups GROUP BY CUBE(((1, a))) HAVING (1, a) IS NULL;
SELECT count(*) FROM row_value_groups GROUP BY GROUPING SETS (((a, b))) HAVING (a, b) < (1, 3);
SELECT max(b) AS a, count(*) FROM row_value_groups GROUP BY (a, b) WITH ROLLUP
HAVING (a, b) IS NULL OR a > 1;
SELECT a, count(*) FROM row_value_groups GROUP BY (a, b);
SELECT (a, b) = (b, a), count(*) FROM row_value_groups GROUP BY (a, b);

-- Unchanged: null-safe equality, STRUCT values, IN lists, different degrees, and the inner fields
-- of nested rows, which compare as structs while the outer row compares field by field.
SELECT id, (w, b) <=> (1, CAST(NULL AS INT)) FROM row_values ORDER BY id;
SELECT id FROM row_values WHERE named_struct('w', w, 'b', b) < named_struct('w', 1, 'b', 3)
ORDER BY id;
SELECT named_struct('w', w, 'b', b) = named_struct('w', 1, 'b', CAST(NULL AS INT)),
  named_struct('w', w, 'b', b) IS NULL FROM row_values WHERE id = 1;
SELECT ((1, NULL), 2) = ((1, NULL), 2), ((1, NULL), NULL) = ((1, NULL), 2);
CREATE TABLE row_structs USING parquet AS SELECT id, named_struct('w', w, 'b', b) AS s FROM row_values;
SELECT id, s = named_struct('w', 1, 'b', 2), s <> named_struct('w', 1, 'b', 2),
  s < named_struct('w', 1, 'b', 3), s >= named_struct('w', 1, 'b', 3),
  s = named_struct('w', 1, 'b', CAST(NULL AS INT)), s IS NULL, s IS NOT NULL
FROM row_structs ORDER BY id;
SELECT id FROM row_values WHERE (w, b) IN ((1, 2), (1, CAST(NULL AS INT))) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) NOT IN ((1, 2)) ORDER BY id;
SELECT (1, 2) = (1, 2, 3);

-- A star field counts as the fields it expands to; the degrees are compared after the expansion.
SELECT id, (r.*, 0) IS NOT NULL, (r.*, 0) IS NULL, NOT ((r.*, 0) IS NULL) FROM row_values r
ORDER BY id;
SELECT id FROM row_values r WHERE (r.*, 0) IS NOT NULL ORDER BY id;
SELECT id FROM row_values r WHERE (r.*, 0) = (1, 1, CAST(NULL AS INT), 0) ORDER BY id;
SELECT id, (r.*, 0) = (2, 1, 2, 0), (r.*, 0) <> (2, 1, 2, 0), (r.*, 0) < (2, 1, 3, 0),
  (r.*, 0) >= (1, 1, 5, 0)
FROM row_values r ORDER BY id;
SELECT id, (r.*, 0) <= (2, 1, 2, 0), (r.*, 0) > (2, 1, 2, 0) FROM row_values r ORDER BY id;
SELECT id FROM row_values r WHERE (r.*, 0) = (1, 2);
SELECT id FROM row_values r WHERE (r.*, 0) < (1, 2);
-- A star written with an alias is a star field too, and stays inside its row, where it is not
-- allowed.
SELECT id FROM row_values r WHERE (r.* AS x, 0) > (1, 2) ORDER BY id;
SELECT id FROM row_values r WHERE (r.* AS x, 0) = (1, 2) ORDER BY id;
SELECT id FROM row_values r WHERE (r.* AS x, 0) IS NULL ORDER BY id;

-- After EXCEPT a row value with a star can be left with one field, compared and tested on its
-- own, or with none, which the SQL standard does not have and which compares and tests as an
-- empty struct.
CREATE TABLE row_value_one (a INT) USING parquet;
INSERT INTO row_value_one VALUES (NULL), (1);
SELECT a, (t.* EXCEPT (a), a) = (t.* EXCEPT (a), a), (t.* EXCEPT (a), a) <> (t.* EXCEPT (a), 1),
  (t.* EXCEPT (a), a) < (t.* EXCEPT (a), 2), (t.* EXCEPT (a), a) >= (t.* EXCEPT (a), 1),
  (t.* EXCEPT (a), a) IS NULL, (t.* EXCEPT (a), a) IS NOT NULL
FROM row_value_one t ORDER BY a;
SELECT a FROM row_value_one t WHERE (t.* EXCEPT (a), a) = (t.* EXCEPT (a), a) ORDER BY a;
SELECT a, (t.* EXCEPT (a), t.* EXCEPT (a)) IS NULL, (t.* EXCEPT (a), t.* EXCEPT (a)) IS NOT NULL,
  (t.* EXCEPT (a), t.* EXCEPT (a)) = (t.* EXCEPT (a), t.* EXCEPT (a)),
  (t.* EXCEPT (a), t.* EXCEPT (a)) < (t.* EXCEPT (a), t.* EXCEPT (a))
FROM row_value_one t ORDER BY a;
SELECT a, (t.* EXCEPT (a), t.* EXCEPT (a)) <= (t.* EXCEPT (a), t.* EXCEPT (a)),
  (t.* EXCEPT (a), t.* EXCEPT (a)) > (t.* EXCEPT (a), t.* EXCEPT (a))
FROM row_value_one t ORDER BY a;
SELECT a, (t.* EXCEPT (a), t.* EXCEPT (a)) <> (t.* EXCEPT (a), t.* EXCEPT (a)),
  (t.* EXCEPT (a), t.* EXCEPT (a)) >= (t.* EXCEPT (a), t.* EXCEPT (a))
FROM row_value_one t ORDER BY a;

-- A NULL field stays unknown when coercion folds its comparison, here an INT against a decimal
-- beyond the BIGINT range, in a leading and in the final position.
SELECT (CAST(NULL AS INT), 0) < (100000000000000000000, 0),
  (CAST(NULL AS INT), 0) >= (-100000000000000000000, 0),
  (0, CAST(NULL AS INT)) < (0, 100000000000000000000),
  (0, CAST(NULL AS INT)) > (0, -100000000000000000000),
  (1, 0) < (100000000000000000000, 0), (0, 1) > (0, -100000000000000000000);
SELECT (100000000000000000000, 0) > (CAST(NULL AS INT), 0),
  (-100000000000000000000, 0) < (CAST(NULL AS INT), 0);
SELECT id, (w, b) < (100000000000000000000, 0), (w, b) <= (1, 100000000000000000000),
  (w, b) > (-100000000000000000000, 0)
FROM row_values ORDER BY id;
-- The same holds for a non-nullable column that grouping makes nullable: the grand-total row.
SELECT id, (id, 0) < (100000000000000000000, 0), (0, id) > (0, -100000000000000000000)
FROM range(1) GROUP BY ROLLUP(id) ORDER BY id;

-- An integral field is never equal to a decimal literal with a fractional part, as the orderings
-- and a scalar = find. The comparison stays exact when a leading field is nondeterministic.
SELECT id, (id, 0) = (1E-30BD, 0), (id, 0) <> (1E-30BD, 0), (id, 0) < (1E-30BD, 0),
  (0, id) = (0, -1E-30BD), (id, 0) = (1.000000000000000000000000000000BD, 0), id = 1E-30BD
FROM range(2) ORDER BY id;
SELECT (CAST(NULL AS BIGINT), 0) = (1E-30BD, 0), (CAST(NULL AS BIGINT), 1) = (1E-30BD, 0);
SELECT id, (1E-30BD, 0) = (id, 0) FROM range(2) ORDER BY id;
SELECT (1E-30BD, 0) = (CAST(NULL AS BIGINT), 0);
SELECT (0D, id) < (0D, 1E-30BD), (rand(0) * 0, id) < (0D, 1E-30BD),
  (rand(0) * 0, id) >= (0D, 1E-30BD), (rand(0) * 0, id, 0) <= (0D, 0, -1E-30BD)
FROM range(1);
-- A foldable field beside a nondeterministic leading field still takes the query's start time,
-- as current_timestamp() does everywhere else in the query.
SELECT (rand(0) * 0, current_timestamp()) > (0D, start_ts),
  (rand(0) * 0, current_timestamp()) <= (0D, start_ts),
  (rand(0) * 0, current_timestamp(), 1) < (0D, start_ts, 2)
FROM (SELECT current_timestamp() AS start_ts) AS v;

-- Every row value comparison coerces a pair as its ordering does, here comparing strings, so
-- exactly one of <, = and > holds for the same rows. A scalar = compares them as timestamps.
SET spark.sql.ansi.enabled=false;
SET spark.sql.legacy.typeCoercion.datetimeToString.enabled=true;
SELECT ('2024-01-02', 1) < (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0),
  ('2024-01-02', 1) > (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0),
  '2024-01-02' < CAST('2024-01-02' AS TIMESTAMP_LTZ);
SELECT ('2024-01-02', 0) = (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0),
  ('2024-01-02', 0) <> (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0),
  ('2024-01-02', 0) < (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0),
  ('2024-01-02', 0) > (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0),
  (0, CAST('2024-01-02' AS TIMESTAMP_LTZ)) = (0, '2024-01-02'),
  (0, CAST('2024-01-02' AS TIMESTAMP_LTZ)) > (0, '2024-01-02'),
  '2024-01-02' = CAST('2024-01-02' AS TIMESTAMP_LTZ);
RESET spark.sql.legacy.typeCoercion.datetimeToString.enabled;
RESET spark.sql.ansi.enabled;

-- The legacy configuration compares row values as structs.
SET spark.sql.legacy.compareRowValuesAsStructs=true;
SELECT id FROM row_values WHERE (w, b) < (1, 3) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) <> (1, 2) ORDER BY id;
SELECT id, (w, b) = (1, 2) FROM row_values ORDER BY id;
SELECT l.id, r.id FROM row_values l JOIN row_values r ON (l.w, l.b) = (r.w, r.b) ORDER BY l.id;
SELECT (NULL, NULL) IS NULL, (1, NULL) IS NOT NULL;
SELECT (rand(0) * 0, 1) < (0, CAST(NULL AS INT));
SELECT id, (r.*, 0) IS NOT NULL FROM row_values r ORDER BY id;
SELECT id FROM row_values r WHERE (r.*, 0) = (1, 1, CAST(NULL AS INT), 0) ORDER BY id;
SELECT (a, b), (a, b) = (1, 2), (a, b) IS NULL, count(*)
FROM row_value_groups GROUP BY (a, b) ORDER BY 1;
SELECT max(b) AS a, count(*) FROM row_value_groups GROUP BY (a, b) WITH ROLLUP
HAVING (a, b) IS NULL OR a > 1;
SELECT a FROM row_value_one t WHERE (t.* EXCEPT (a), a) = (t.* EXCEPT (a), a) ORDER BY a;
SELECT id, s = named_struct('w', 1, 'b', 2), s <> named_struct('w', 1, 'b', 2),
  s < named_struct('w', 1, 'b', 3), s >= named_struct('w', 1, 'b', 3),
  s = named_struct('w', 1, 'b', CAST(NULL AS INT)), s IS NULL, s IS NOT NULL
FROM row_structs ORDER BY id;
SET spark.sql.legacy.compareRowValuesAsStructs=false;

DROP VIEW row_value_groups;
DROP TABLE row_value_one;
DROP TABLE row_structs;
DROP TABLE row_values;
