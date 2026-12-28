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

-- ASSERT: both forms and the empty constructor are gated, but STRUCT remains unchanged.
SET spark.sql.objectType.enabled=false;
SELECT object('a', 1);
SELECT object(1 AS a);
SELECT object();
SELECT struct(1 AS a, 2 AS b);
SELECT named_struct('a', 1, 'b', 2);
