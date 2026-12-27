--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false

-- ASSERT: empty OBJECT is allowed.
SELECT typeof(CAST(NULL AS OBJECT<>));

-- ASSERT ERROR: duplicate attributes, including case-insensitive matches, are rejected.
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));
SELECT typeof(CAST(NULL AS OBJECT<A INT, a INT>));
SELECT typeof(CAST(NULL AS ARRAY<OBJECT<A INT, a INT>>));

-- ASSERT ERROR: empty attribute names are rejected.
SELECT typeof(CAST(NULL AS OBJECT<`` INT>));

-- ASSERT: STRUCT still accepts duplicate and empty field names.
SELECT typeof(CAST(NULL AS STRUCT<A INT, a INT, `` INT>));

SET spark.sql.caseSensitive=true;

-- ASSERT: differently cased names are distinct under the case-sensitive resolver.
SELECT typeof(CAST(NULL AS OBJECT<A INT, a INT>));

-- ASSERT ERROR: exact duplicates and empty names are still rejected.
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));
SELECT typeof(CAST(NULL AS OBJECT<`` INT>));

SET spark.sql.objectType.enabled=false;

-- ASSERT ERROR: OBJECT syntax is gated before attribute validation when disabled.
SELECT typeof(CAST(NULL AS OBJECT<>));
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));

-- ASSERT: disabling OBJECT does not affect STRUCT.
SELECT typeof(CAST(NULL AS STRUCT<A INT, a INT, `` INT>));

-- ASSERT: DESCRIBE and EXPLAIN show the OBJECT type and its attributes.
SET spark.sql.objectType.enabled=true;
DESCRIBE QUERY SELECT object('a', 1, 'n', object('x', 'y')) AS o;
EXPLAIN EXTENDED SELECT object('a', 1, 'n', object('x', 'y')) AS o;
EXPLAIN EXTENDED SELECT CAST(NULL AS OBJECT<firstname STRING, `last name` STRING>) AS o;

-- OBJECT_PICK projects source attributes in key order and preserves OBJECT identity.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_pick(object('a', 1, 'b', 'x'), 'b', 'a');
SELECT typeof(object_pick(object('a', 1, 'b', 'x'), 'b', 'a'));
SELECT typeof(object_pick(object('Camel', 1, 'b', 2), 'camel'));
SELECT object_pick(
  object('a', CAST(NULL AS INT), 'nested', object('x', 2)), 'nested', 'a');
SELECT object_pick(CAST(NULL AS OBJECT<a INT, b STRING>), 'b');
-- Attributes that ROLLUP makes nullable.
SELECT object_pick(object('x', id, 'y', 1), 'y', 'x') FROM range(2)
  GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_pick(object('s', s), 's') FROM VALUES ('q') t(s) GROUP BY ROLLUP(s) ORDER BY s;
-- A nested OBJECT attribute that ROLLUP makes nullable.
SELECT object_pick(object('n', object('x', id)), 'n') FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_pick(object('n', array(object('x', id))), 'n') FROM range(2) GROUP BY ROLLUP(id)
  ORDER BY id;

-- ASSERT ERROR: at least one key is required.
SELECT object_pick(object('a', 1));

-- ASSERT ERROR: keys must resolve once, be unique, and be nonempty foldable strings.
SELECT object_pick(object('a', 1), 'missing');
SELECT object_pick(object('a', 1), 'a', 'A');
SELECT object_pick(object('a', 1), k) FROM VALUES ('a') AS t(k);
SELECT object_pick(object('a', 1), NULL);
SELECT object_pick(object('a', 1), '');
SELECT object_pick(object('a', 1), 1);

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_pick(named_struct('a', 1), 'a');

SET spark.sql.caseSensitive=true;
SELECT object_pick(object('A', 1, 'a', 2), 'a', 'A');
-- ASSERT ERROR: differently cased keys do not resolve in case-sensitive mode.
SELECT object_pick(object('a', 1), 'A');

-- ASSERT ERROR: OBJECT_PICK is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_pick(named_struct('a', 1), 'a');

-- Equality compares OBJECT values whose attribute names match in order (SPARK-62160).
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SET spark.sql.ansi.enabled=true;
SELECT object('a', 1, 'b', 2) = object('a', 1, 'b', 2);
SELECT object('a', 1, 'b', 2) = object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <> object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <=> object('a', 1, 'b', 2);
SELECT object('a', 1) <=> NULL;
SELECT object('a', 1) IS DISTINCT FROM object('a', 2);
SELECT object('a', 1) IS DISTINCT FROM object('a', 1);
SELECT object('a', 1) IS NOT DISTINCT FROM object('a', 1);
SELECT object('a', 1) IS NOT DISTINCT FROM object('a', 2);

-- Attribute names match under the case-insensitive resolver.
SELECT object('a', 1) = object('A', 1);
SET spark.sql.caseSensitive=true;
SELECT object('a', 1) = object('A', 1);
SET spark.sql.caseSensitive=false;

-- Corresponding attribute types coerce like STRUCT fields.
SELECT object('a', 1) = object('a', 1L);
SELECT object('a', 1) = object('a', CAST(NULL AS BIGINT));
SELECT object('a', CAST(NULL AS INT)) = object('a', CAST(NULL AS INT));
SELECT object('n', object('x', 1)) = object('n', object('x', 1));
SELECT object('n', object('x', 1)) = object('n', object('x', 2));
SELECT object() = object();
SELECT object() <=> CAST(NULL AS OBJECT<>);

-- Empty OBJECT and nonempty OBJECT are different types.
SELECT object() = object('a', 1);

-- ASSERT ERROR: name, order, and attribute-type mismatches fail analysis.
SELECT object('a', 1, 'b', 2) = object('a', 1, 'c', 2);
SELECT object('a', 1, 'b', 2) = object('b', 2, 'a', 1);
SELECT object('a', 1) = object('a', 'x');

-- ASSERT ERROR: OBJECT and STRUCT remain incompatible in equality.
SELECT object('a', 1) = named_struct('a', 1);

-- STRUCT equality remains positional and name-insensitive.
SELECT named_struct('a', 1) = named_struct('b', 1);
SELECT named_struct('a', 1, 'b', 2) = named_struct('b', 2, 'a', 1);
SELECT named_struct('a', CAST(NULL AS INT)) = named_struct('a', CAST(NULL AS INT));

-- ASSERT ERROR: ordering comparisons still reject OBJECT.
SELECT object('a', 1) < object('a', 2);
SELECT object('a', 1) <= object('a', 2);
SELECT object('a', 1) > object('a', 2);
SELECT object('a', 1) >= object('a', 2);
SELECT o FROM (SELECT object('a', 1) AS o) ORDER BY o;

-- ASSERT ERROR: explicit CAST between distinct OBJECT types stays rejected.
SELECT CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS OBJECT<a BIGINT>);

-- Optimizer nullability changes on one side of an OBJECT equality keep the plan valid.
SELECT object('a', r.id) = object('a', IF(l.id = 1, NULL, l.id))
  FROM range(3) l LEFT JOIN range(3) r ON l.id = r.id WHERE r.id >= 0
  ORDER BY l.id;
SELECT object('a', IF(1 = 1, id, NULL)) = object('a', IF(id = 1, NULL, id))
  FROM range(3) ORDER BY id;
SELECT l.id
  FROM range(3) l JOIN range(3) r
    ON object('a', IF(1 = 1, l.id, NULL)) = object('a', IF(r.id = 1, NULL, r.id))
  ORDER BY l.id;

-- NULLIF and USING with OBJECT equality.
SELECT NULLIF(object('a', 1), object('a', 1)), NULLIF(object('a', 1), object('a', 2));
SELECT o FROM (SELECT object('a', 1) AS o) l JOIN (SELECT object('a', 1L) AS o) r USING (o);

-- ASSERT ERROR: OBJECT nested inside ARRAY or STRUCT is not yet comparable for equality.
SELECT array(object('a', 1)) = array(object('a', 1));
