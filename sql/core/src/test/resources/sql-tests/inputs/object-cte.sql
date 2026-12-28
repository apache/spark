-- CTEs over OBJECT columns.
--SET spark.sql.catalog.testcat=org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
SET spark.sql.objectType.enabled=true;

CREATE TEMPORARY VIEW src AS
  SELECT id, object('a', id, 'b', string(id)) AS o FROM VALUES (0), (1), (2), (NULL) AS t(id);

WITH t AS (SELECT id, o FROM src) SELECT id, o, o.a, typeof(o) FROM t;
-- A CTE over another CTE, with a column alias.
WITH t AS (SELECT o FROM src), u(p) AS (SELECT o FROM t WHERE o.a > 0) SELECT p.b, p FROM u;
-- A nested CTE and a CTE in a subquery.
WITH t AS (WITH s AS (SELECT o FROM src) SELECT o FROM s WHERE o.a = 1) SELECT * FROM t;
SELECT (WITH t AS (SELECT o FROM src WHERE id = 2) SELECT o FROM t) AS o;
-- More than one reference to a CTE.
WITH t AS (SELECT id, o FROM src) SELECT x.o.a, y.o.b FROM t x JOIN t y ON x.id = y.id;
WITH t AS (SELECT id, o FROM src) SELECT x.id FROM t x JOIN t y ON x.o = y.o;
WITH t AS (SELECT id, o FROM src) SELECT o FROM t UNION ALL SELECT o FROM t WHERE id = 1;
-- Each reference filters on another attribute of the materialized CTE.
WITH t AS MATERIALIZED (SELECT id, o FROM src)
SELECT x.o.a, y.o.b FROM t x JOIN t y ON x.id = y.id WHERE x.o.a > 0 AND y.o.b < '2';
-- OBJECT values nested in other types.
WITH t AS (
  SELECT array(o) AS l, map('k', o) AS m, named_struct('o', o) AS s FROM src WHERE id = 1)
SELECT l[0].a, m['k'].b, s.o.a, l, m, s FROM t;

-- Recursive CTEs.
WITH RECURSIVE r(n, o) AS (
  SELECT 1, object('a', 'x') UNION ALL SELECT n + 1, o FROM r WHERE n < 3)
SELECT n, o, o.a FROM r;
WITH RECURSIVE r(o) AS (
  SELECT object('a', nullif(1, 0)) UNION ALL SELECT object('a', o.a + 1) FROM r WHERE o.a < 3)
SELECT o FROM r;
-- ASSERT ERROR: the attributes of the two parts have different names. STRUCT accepts that.
WITH RECURSIVE r(o) AS (
  SELECT object('a', nullif(1, 0)) UNION ALL SELECT object('b', o.a + 1) FROM r WHERE o.a < 3)
SELECT o FROM r;

-- A CTE in a view and in an INSERT.
CREATE TEMPORARY VIEW v AS
  WITH t AS (SELECT id, o FROM src) SELECT x.o AS p, y.o.b FROM t x JOIN t y ON x.id = y.id;
SELECT p, p.a, b FROM v;
DROP VIEW v;
CREATE TABLE testcat.tgt (o OBJECT<a: BIGINT, b: STRING>);
WITH t AS (SELECT o FROM src WHERE o.a > 0) INSERT INTO testcat.tgt SELECT o FROM t;
SELECT o FROM testcat.tgt;
DROP TABLE testcat.tgt;

DROP VIEW src;
