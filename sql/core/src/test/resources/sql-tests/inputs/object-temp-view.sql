-- Temporary views over OBJECT columns.
SET spark.sql.objectType.enabled=true;

CREATE TEMPORARY VIEW v AS
  SELECT id, object('a', id, 'B', string(id)) AS o FROM VALUES (0), (1), (NULL) AS t(id);
SELECT id, o, o.a, o.b, typeof(o) FROM v;
DESCRIBE v;
SELECT x.id FROM v x JOIN v y ON x.o = y.o;
-- A view over a view, with a column alias.
CREATE TEMPORARY VIEW w(p) AS SELECT o FROM v WHERE o.a > 0;
SELECT p.b, p FROM w;
-- Changing a view to another OBJECT type.
CREATE OR REPLACE TEMPORARY VIEW w AS SELECT object('z', 1) AS p;
SELECT p, p.z FROM w;
ALTER VIEW w AS SELECT array(o) AS l, map('k', o) AS m, named_struct('o', o) AS s FROM v;
SELECT l[0].a, m['k'].b, s.o.a FROM w;
DESCRIBE w;
-- A global temporary view.
CREATE GLOBAL TEMPORARY VIEW object_gv AS SELECT o FROM v WHERE id = 1;
SELECT o, o.a FROM global_temp.object_gv;
DROP VIEW global_temp.object_gv;
-- A cached view.
CACHE TABLE v;
SELECT o.a, o FROM v WHERE o.a = 1;
UNCACHE TABLE v;

-- A view keeps the case sensitivity it was created under; a query over it uses its own.
CREATE OR REPLACE TEMPORARY VIEW w AS SELECT o.b AS b, o FROM v WHERE id = 1;
SET spark.sql.caseSensitive=true;
SELECT b, o.B FROM w;
SELECT o.b FROM w;
RESET spark.sql.caseSensitive;

-- The optimizer proves that an attribute of the view is NOT NULL.
CREATE OR REPLACE TEMPORARY VIEW w AS
  SELECT object('a', nullif(id, NULL)) AS o, array(object('b', if(1 = 1, id, NULL))) AS l
  FROM range(3);
SELECT o, o.a, l FROM w;
-- A view stays valid when an attribute of the view under it becomes NOT NULL.
CREATE TEMPORARY VIEW u AS SELECT object('a', nullif(id, 1)) AS o FROM range(3);
CREATE OR REPLACE TEMPORARY VIEW w AS SELECT o FROM u;
SELECT o FROM w;
CREATE OR REPLACE TEMPORARY VIEW u AS SELECT object('a', id) AS o FROM range(3);
SELECT o, o.a FROM w;
-- The attribute has a narrower type now, which the view casts to BIGINT.
CREATE OR REPLACE TEMPORARY VIEW u AS SELECT object('a', int(id)) AS o FROM range(3);
SELECT o, typeof(o) FROM w;
-- ASSERT ERROR: the attribute has another type now.
CREATE OR REPLACE TEMPORARY VIEW u AS SELECT object('a', string(id)) AS o FROM range(3);
SELECT o FROM w;
DROP VIEW u;

-- ASSERT ERROR: the view needs the type to be enabled.
SET spark.sql.objectType.enabled=false;
SELECT o FROM v;
SET spark.sql.objectType.enabled=true;
SELECT o FROM v WHERE id = 1;

DROP VIEW w;
DROP VIEW v;
