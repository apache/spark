-- Assignments to parts of variables (SPARK-63540).
--SET spark.sql.assignmentTargets.enabled=true

DECLARE VARIABLE s DEFAULT named_struct('a', 1, 'b', 'one', 'c', named_struct('x', 10, 'y', 20));
DECLARE VARIABLE p STRUCT<a INT, b INT>;
DECLARE VARIABLE nn STRUCT<a INT NOT NULL, b INT>;
DECLARE VARIABLE i INT DEFAULT 0;
DECLARE VARIABLE m MAP<STRING, INT> DEFAULT map('a', 1);
DECLARE VARIABLE arr ARRAY<STRUCT<f INT>> DEFAULT array(named_struct('f', 1));

-- Fields by name and by subscript. The value is cast to the type of the field.
SET VAR s.a = 5;
SELECT s;
SET VAR s['c'].x = '11', session.s.b = 'two', i = s.a;
SELECT s, i;

-- All values are computed before the first assignment.
SET VAR s.a = s.c.x, s.c.x = s.a;
SELECT s;

-- An assignment to a field of NULL creates the struct.
SET VAR p.a = 1;
SELECT p;
SET VAR s.c = NULL;
SET VAR s.c.y = 21;
SELECT s;

-- The new struct must have values for its NOT NULL fields.
SET VAR nn.b = 1;
SET VAR nn.a = 1;
SET VAR nn.a = NULL;
SELECT nn;

-- The query form. Without a row, the targets become NULL, and the other fields are kept.
SET VAR (s.a, i, s.c.x) = (SELECT 7, 8, 9);
SELECT s, i;
SET VAR (s.a, i) = (SELECT 1, 2 WHERE false);
SELECT s, i;
SET VAR (s.a) = (SELECT id FROM range(2));
SET VAR (s.a, i) = (SELECT 1);

-- Values that cannot be stored in the field.
SET VAR s.a = 'abc';
SET VAR s.a = 3000000000;
SET VAR s.a = array(1);

-- Targets that do not exist.
SET VAR nosuch.a = 1;
SET VAR s.nosuch = 1;
SET VAR i.a = 1;
SET VAR s[0] = 1;
SET VAR arr.f = 1;

-- Map values. The key is cast to the key type. These are scripts because the plan of a statement
-- that reads the new map has its hash code, which is not stable.
--QUERY-DELIMITER-START
BEGIN
  DECLARE m MAP<STRING, INT> DEFAULT map('a', 1);
  SET m['b'] = 2, m.c = m['a'] + 2;
  SET m[7] = '8';
  SELECT array_sort(map_entries(m)) AS m;
END;
--QUERY-DELIMITER-END
SET VAR m[NULL] = 1;

-- Array elements. An array is padded with NULL.
SET VAR arr[0].f = 5, arr[2].f = 6;
SELECT arr;
SET VAR i = 1;
SET VAR arr[i] = named_struct('f', 7), i = size(arr);
SELECT arr, i;
SET VAR arr[-1] = NULL;
SET VAR arr[NULL].f = 1;
SET VAR arr[1.0] = NULL;
SET VAR arr[2147483647] = NULL;

-- UNSET removes a map key, and creates nothing.
--QUERY-DELIMITER-START
BEGIN
  DECLARE m MAP<STRING, INT> DEFAULT map('a', 1, 'b', 2);
  DECLARE n MAP<STRING, INT>;
  SET m['b'] = UNSET, m['nosuch'] = UNSET, n['a'] = UNSET;
  SELECT m, n;
END;
--QUERY-DELIMITER-END
SET VAR arr[0] = UNSET;

-- Subscripts must be constant.
SET VAR arr[CAST(rand() AS INT)] = NULL;
SET VAR arr[(SELECT 0)] = NULL;
SET VAR m[raise_error('x')] = 1;
SET VAR arr[f] = NULL;

-- The values of subscripts are compared.
SET VAR arr[0] = NULL, arr[1 - 1].f = 1;
SET VAR m.a = 1, m['a'] = UNSET;

-- Keywords.
SET VAR s.a = DEFAULT;
SET VAR s.a = UNSET;
SET VAR i = UNSET;

-- Duplicate and overlapping targets.
SET VAR s.a = 1, s['A'] = 2;
SET VAR s.c.x = 1, s.a = 1, s.c = NULL;
SET VAR s = NULL, session.s.a = 1;

-- The failed statements do not change the variables.
SELECT s, i, m, arr;

-- Without the feature, only whole variables can be assigned.
SET spark.sql.assignmentTargets.enabled=false;
SET VAR s.a = 1;
SET VAR s['a'] = 1;
SET spark.sql.assignmentTargets.enabled=true;

DROP TEMPORARY VARIABLE s;
DROP TEMPORARY VARIABLE p;
DROP TEMPORARY VARIABLE nn;
DROP TEMPORARY VARIABLE i;
DROP TEMPORARY VARIABLE m;
DROP TEMPORARY VARIABLE arr;
