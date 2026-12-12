CREATE TEMPORARY VIEW tbl_view AS SELECT * FROM VALUES
  (10, "name1", named_struct("f1", 1, "s2", named_struct("f2", 101, "f3", "a"))),
  (20, "name2", named_struct("f1", 2, "s2", named_struct("f2", 202, "f3", "b"))),
  (30, "name3", named_struct("f1", 3, "s2", named_struct("f2", 303, "f3", "c"))),
  (40, "name4", named_struct("f1", 4, "s2", named_struct("f2", 404, "f3", "d"))),
  (50, "name5", named_struct("f1", 5, "s2", named_struct("f2", 505, "f3", "e"))),
  (60, "name6", named_struct("f1", 6, "s2", named_struct("f2", 606, "f3", "f"))),
  (70, "name7", named_struct("f1", 7, "s2", named_struct("f2", 707, "f3", "g")))
AS tbl_view(id, name, data);

CREATE TABLE ids (id INT) USING CSV;

-- Happy path
-- EXCEPT basic scenario
SELECT * FROM tbl_view;
SELECT * EXCEPT (id) FROM tbl_view;
SELECT * EXCEPT (name) FROM tbl_view;
-- EXCEPT named structs
SELECT * EXCEPT (data) FROM tbl_view;
SELECT * EXCEPT (data.f1) FROM tbl_view;
SELECT * EXCEPT (data.s2) FROM tbl_view;
SELECT * EXCEPT (data.s2.f2) FROM tbl_view;
SELECT * EXCEPT (data.f1, data.s2) FROM tbl_view;
-- EXCEPT all columns
SELECT * EXCEPT (id, name, data) FROM tbl_view;
-- EXCEPT special character names
SELECT * EXCEPT (`a-b-c`) FROM (SELECT 1 a_b_c, 2 `a-b-c`);
-- EXCEPT qualified star
SELECT tbl_view.* EXCEPT (name) FROM tbl_view;
INSERT INTO ids
SELECT * EXCEPT (name, data) FROM tbl_view;
SELECT * FROM ids;
-- EXCEPT qualified columns
SELECT * EXCEPT (ids.id) FROM ids;
-- EXCEPT structs
SELECT data.* EXCEPT (s2) FROM tbl_view;
SELECT data.* EXCEPT (s2.f2) FROM tbl_view;
SELECT data.s2.* EXCEPT (f2) FROM tbl_view;
-- EXCEPT a name that matches more than one column
SELECT * EXCEPT (id) FROM (SELECT id, name, id FROM tbl_view WHERE id = 10);
SELECT * EXCEPT (id) FROM (SELECT id, name, id + 1 AS id FROM tbl_view WHERE id = 10);
SELECT * EXCEPT (id) FROM (
  SELECT id, name, id FROM tbl_view WHERE id = 10
  UNION ALL
  SELECT id, name, id FROM tbl_view WHERE id = 20);
SELECT * EXCEPT (data.f1) FROM (SELECT data, id, data AS data FROM tbl_view WHERE id = 10);

-- Errors
-- EXCEPT missing brackets
SELECT * EXCEPT name FROM tbl_view;
-- EXCEPT no columns
SELECT * EXCEPT() name FROM tbl_view;
-- EXCEPT invalid column
SELECT * EXCEPT(invalid_column) FROM tbl_view;
-- EXCEPT find invalid column
SELECT * EXCEPT(id, invalid_column) FROM tbl_view;
-- EXCEPT duplicate column
SELECT * EXCEPT(id, id) FROM tbl_view;
-- EXCEPT overlapping columns
SELECT * EXCEPT(data.s2, data.s2.f2) FROM tbl_view;
-- EXCEPT map and array elements
SELECT * EXCEPT (m.k) FROM VALUES (map('k', 1)) AS t(m);
SELECT * EXCEPT (a.x) FROM VALUES (array(named_struct('x', 1))) AS t(a);

DROP VIEW tbl_view;

CREATE TEMPORARY VIEW v1 AS VALUES (1, 2, NULL, 4, 5) AS T(c1, c2, c3, c4, c5);
-- star tests in select list
SELECT coalesce(*) FROM v1;
SELECT coalesce(* EXCEPT(c1, c2)) FROM v1;
SELECT array(*) FROM v1;
SELECT array(v1.*) FROM v1;
SELECT concat_ws(',', *) FROM v1;

-- This is just SELECT *
SELECT (*) FROM v1;

SELECT struct(*) FROM v1;
SELECT greatest(*) FROM v1;
SELECT 5 IN (*) FROM v1;
SELECT c1.* FROM VALUES(named_struct('a', 1, 'b', 2), 10, 20) as t(c1, c2, c3);

-- star outside of select list
SELECT 1 FROM v1 WHERE coalesce(*) = 1;
SELECT 1 FROM v1 WHERE array(*) = array(1, 2, NULL, 4, 5);
SELECT 1 FROM v1 WHERE 4 IN (*);
SELECT T.* FROM v1, LATERAL (SELECT  v1.*) AS T(c1, c2, c3, c4, c5);
SELECT T.* FROM v1, LATERAL (SELECT  COALESCE(v1.*)) AS T(x);

-- EXCEPT a nested field preserves the nullness of the enclosing struct
CREATE TEMPORARY VIEW nullable_struct AS SELECT * FROM VALUES
  (0, CAST(NULL AS STRUCT<a: INT, b: INT, s2: STRUCT<c: INT, d: INT>>)),
  (1, named_struct("a", 1, "b", 11, "s2", CAST(NULL AS STRUCT<c: INT, d: INT>))),
  (2, named_struct("a", 2, "b", 22, "s2", named_struct("c", 222, "d", 2222)))
AS nullable_struct(id, data);

SELECT * EXCEPT (data.a) FROM nullable_struct;
SELECT id, data IS NULL FROM (SELECT * EXCEPT (data.a) FROM nullable_struct);
SELECT id, data IS NULL, data.s2 IS NULL FROM (SELECT * EXCEPT (data.s2.c) FROM nullable_struct);
SELECT data.* EXCEPT (s2.c) FROM nullable_struct;

-- EXCEPT every field of a STRUCT yields an empty STRUCT for both NULL and non-NULL inputs; an
-- enclosing STRUCT that keeps other fields stays NULL when it is NULL
SELECT * EXCEPT (data.a, data.b, data.s2) FROM nullable_struct;
SELECT id, data IS NULL FROM (SELECT * EXCEPT (data.a, data.b, data.s2) FROM nullable_struct);
SELECT * EXCEPT (data.s2.c, data.s2.d) FROM nullable_struct;

-- The rebuilt STRUCT reads the NULL test of the struct, so grouping by the kept fields alone
-- does not cover it
SELECT * EXCEPT (data.a) FROM nullable_struct GROUP BY id, data.b, data.s2;
SELECT * EXCEPT (data.a) FROM nullable_struct GROUP BY id, data IS NULL, data.b, data.s2;
SELECT * EXCEPT (data.s2.c) FROM nullable_struct GROUP BY id, data IS NULL, data.a, data.b, data.s2.d;
SELECT * EXCEPT (data.s2.c) FROM nullable_struct
  GROUP BY id, data IS NULL, data.s2 IS NULL, data.a, data.b, data.s2.d;

-- A nullable struct gets the NULL guard, so the rows ROLLUP adds return NULL
SELECT * EXCEPT (data.a) FROM nullable_struct GROUP BY ROLLUP (id, data);

DROP VIEW nullable_struct;

-- Grouping analytics makes a grouping column nullable only after the star expands, so a NOT NULL
-- struct is rebuilt without the NULL guard and its subtotal rows return a struct of NULL fields
CREATE TEMPORARY VIEW not_null_struct AS SELECT * FROM VALUES
  (1, named_struct("a", 1, "b", 11)),
  (2, named_struct("a", 2, "b", 22))
AS not_null_struct(id, data);

SELECT * EXCEPT (data.a) FROM not_null_struct GROUP BY ROLLUP (id, data);
SELECT * EXCEPT (data.a) FROM not_null_struct GROUP BY CUBE (id, data);
SELECT * EXCEPT (data.a) FROM not_null_struct GROUP BY GROUPING SETS ((id, data), ());

DROP VIEW not_null_struct;
