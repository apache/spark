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

-- Unchanged: null-safe equality, STRUCT values, IN lists, different degrees, row values with a
-- star field, and the inner fields of nested rows, which compare as structs while the outer row
-- compares field by field.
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
SELECT id, (r.*, 0) IS NOT NULL FROM row_values r ORDER BY id;
SELECT id FROM row_values r WHERE (r.*, 0) = (1, 1, CAST(NULL AS INT), 0) ORDER BY id;

-- The legacy configuration compares row values as structs.
SET spark.sql.legacy.rowValueComparison.asStruct=true;
SELECT id FROM row_values WHERE (w, b) < (1, 3) ORDER BY id;
SELECT id FROM row_values WHERE (w, b) <> (1, 2) ORDER BY id;
SELECT id, (w, b) = (1, 2) FROM row_values ORDER BY id;
SELECT l.id, r.id FROM row_values l JOIN row_values r ON (l.w, l.b) = (r.w, r.b) ORDER BY l.id;
SELECT (NULL, NULL) IS NULL, (1, NULL) IS NOT NULL;
SELECT (rand(0) * 0, 1) < (0, CAST(NULL AS INT));
SELECT id, s = named_struct('w', 1, 'b', 2), s <> named_struct('w', 1, 'b', 2),
  s < named_struct('w', 1, 'b', 3), s >= named_struct('w', 1, 'b', 3),
  s = named_struct('w', 1, 'b', CAST(NULL AS INT)), s IS NULL, s IS NOT NULL
FROM row_structs ORDER BY id;
SET spark.sql.legacy.rowValueComparison.asStruct=false;

DROP TABLE row_structs;
DROP TABLE row_values;
