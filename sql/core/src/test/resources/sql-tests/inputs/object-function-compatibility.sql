--SET spark.sql.objectType.enabled=false
--SET spark.sql.functionResolution.sessionOrder=second
--SET spark.sql.path.enabled=false
--SET spark.sql.ansi.enabled=true

CREATE FUNCTION default.object(a INT, b INT) RETURNS INT RETURN a + b + 100;
CREATE TEMPORARY FUNCTION object(a INT, b INT) RETURNS INT RETURN a + b + 10;
CREATE TEMPORARY FUNCTION object_control(a INT, b INT) RETURNS INT RETURN a + b + 10;
SELECT object(3, 4), `object`(3, 4), default.object(3, 4), session.object(3, 4);
SELECT object_control(*), object(*), `object`(t.*) FROM VALUES (3, 4) AS t(a, b);
SET spark.sql.functionResolution.sessionOrder=last;
SELECT object(3, 4), object(*) FROM VALUES (3, 4) AS t(a, b);
SET spark.sql.functionResolution.sessionOrder=second;
DROP TEMPORARY FUNCTION object;
SELECT object(3, 4), object(*) FROM VALUES (3, 4) AS t(a, b);
DROP FUNCTION default.object;
DROP TEMPORARY FUNCTION object_control;
SELECT object('a', 1);
SELECT object(1 AS a);
SELECT object(*) FROM VALUES (3, 4) AS t(a, b);
SELECT struct(1 AS a), abs(-2);
