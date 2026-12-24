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

-- ASSERT ERROR: alias and alternating forms cannot be mixed.
SELECT object('a', 1 AS b);
SELECT object(1 AS a, 2);
SELECT object(1 AS (a, b));
SELECT object(*);
SELECT object(a => 1);

SET spark.sql.caseSensitive=true;
SELECT typeof(object('A', 1, 'a', 2));
SELECT object(1 AS A, 2 AS a);

-- ASSERT: both forms and the empty constructor are gated, but STRUCT remains unchanged.
SET spark.sql.objectType.enabled=false;
SELECT object('a', 1);
SELECT object(1 AS a);
SELECT object();
SELECT struct(1 AS a, 2 AS b);
SELECT named_struct('a', 1, 'b', 2);
