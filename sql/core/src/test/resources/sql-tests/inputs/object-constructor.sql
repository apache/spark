-- Constructor forms preserve attribute order and independent value types.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SET spark.sql.ansi.enabled=true;
SELECT typeof(object('a', 1, 'b', 2.0));
SELECT object('a', 1, 'b', 2);
SELECT object(1 AS a, 2 AS b);
SELECT typeof(object());
SELECT object();
SELECT object(concat('A', 'b'), 1, 'nested', object('x', 2));
SELECT typeof(object('s', named_struct('x', 1)));
SELECT object('a', CAST(NULL AS INT), 'b', 2);

-- ASSERT ERROR: names must be non-null, nonempty, foldable strings and unique.
SELECT object('a');
SELECT object(1, 2);
SELECT object(NULL, 1);
SELECT object(CAST(NULL AS STRING), 1);
SELECT object('', 1);
SELECT object('a', 1, 'a', 2);
SELECT object('A', 1, 'a', 2);
SELECT object(1 AS A, 2 AS a);
SELECT object(1 AS ``);
SELECT object(k, 1) FROM VALUES ('a') AS t(k);

-- ASSERT ERROR: mixed alias and alternating forms, multi-name alias, star and named arguments.
SELECT object('a', 1 AS b);
SELECT object(1 AS a, 2);
SELECT object(1 AS (a, b));
SELECT object(*);
SELECT object(a => 1);

SET spark.sql.caseSensitive=true;
SELECT typeof(object('A', 1, 'a', 2));
SELECT object(1 AS A, 2 AS a);

-- An attribute keeps the metadata of its value, as a STRUCT field does. A CHAR(5) value read from
-- the attribute is still a CHAR(5): it is compared with padding, and CTAS keeps the type.
CREATE TABLE object_char (c CHAR(5) COMMENT 'padded', s STRING) USING parquet;
INSERT INTO object_char VALUES ('ab', 'x');
SELECT count(*) FROM (SELECT object('c', c).c AS d FROM object_char) WHERE d = 'ab';
SELECT count(*) FROM (SELECT named_struct('c', c).c AS d FROM object_char) WHERE d = 'ab';
CREATE TABLE object_char_copy USING parquet AS SELECT object('c', c).c AS d FROM object_char;
DESCRIBE object_char_copy;
DROP TABLE object_char_copy;
-- ASSERT: OBJECT types that differ only in metadata match, also in a STRUCT inside the OBJECT.
SELECT array(object('c', c), object('c', s)) FROM object_char;
SELECT if(s = 'x', object('s', named_struct('c', c)), object('s', named_struct('c', s)))
  FROM object_char;
SELECT object('s', named_struct('c', c)) AS o FROM object_char
  UNION ALL SELECT object('s', named_struct('c', s)) FROM object_char;
SELECT CASE WHEN s = 'y' THEN object('c', c) WHEN s = 'x' THEN object('c', s) ELSE NULL END,
  coalesce(NULL, object('c', c), object('c', s)), array(object('c', c), NULL, object('c', s))
  FROM object_char;
SELECT * FROM (SELECT object('c', c) AS x, object('c', s) AS y, 1 AS p, 2L AS q FROM object_char)
  UNPIVOT ((o, n) FOR k IN ((x, p), (y, q)));
-- ASSERT: OBJECT types that differ only in metadata can also be compared.
SELECT arrays_overlap(array(object('c', c)), array(object('c', s))) FROM object_char;
-- ASSERT: OBJECT types that differ in nullability get a common type.
SELECT array(object('c', c), object('c', 'x')) FROM object_char;
DROP TABLE object_char;

-- ASSERT: both forms and the empty constructor are gated, but STRUCT remains unchanged.
SET spark.sql.objectType.enabled=false;
SELECT object('a', 1);
SELECT object(1 AS a);
SELECT object();
SELECT struct(1 AS a, 2 AS b);
SELECT named_struct('a', 1, 'b', 2);
