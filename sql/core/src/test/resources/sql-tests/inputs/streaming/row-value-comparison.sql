-- Row value comparisons and IS [NOT] NULL over streaming input compare field by field, as in
-- batch queries; the legacy configuration compares row values as structs.

DROP TABLE IF EXISTS streaming_sql_golden_row_value_source;
DROP TABLE IF EXISTS streaming_sql_golden_row_value_sink;
DROP TABLE IF EXISTS streaming_sql_golden_row_value_filter_sink;
DROP TABLE IF EXISTS streaming_sql_golden_row_value_join_sink;
DROP TABLE IF EXISTS streaming_sql_golden_row_value_legacy_sink;
DROP TABLE IF EXISTS streaming_sql_golden_row_value_legacy_join_sink;

CREATE TABLE streaming_sql_golden_row_value_source (id INT, w INT, b INT) USING parquet;
INSERT INTO streaming_sql_golden_row_value_source VALUES
  (1, 1, NULL), (2, 1, 2), (3, NULL, 1), (4, 2, 0), (5, NULL, NULL);

-- Predicates in a projection.
CREATE TABLE streaming_sql_golden_row_value_sink (
  id INT, eq BOOLEAN, ne BOOLEAN, lt BOOLEAN, ge BOOLEAN, is_null BOOLEAN, not_null BOOLEAN)
USING parquet;

CREATE FLOW streaming_sql_golden_row_value_flow AS
INSERT INTO streaming_sql_golden_row_value_sink BY NAME
SELECT id, (w, b) = (1, 2) AS eq, (w, b) <> (1, 2) AS ne, (w, b) < (1, 3) AS lt,
  (w, b) >= (1, 3) AS ge, (w, b) IS NULL AS is_null, (w, b) IS NOT NULL AS not_null
FROM STREAM(streaming_sql_golden_row_value_source);

REFRESH FLOW streaming_sql_golden_row_value_flow;

SELECT * FROM streaming_sql_golden_row_value_sink ORDER BY id;

-- A filter keeps only the rows whose comparison is true.
CREATE TABLE streaming_sql_golden_row_value_filter_sink (id INT) USING parquet;

CREATE FLOW streaming_sql_golden_row_value_filter_flow AS
INSERT INTO streaming_sql_golden_row_value_filter_sink BY NAME
SELECT id FROM STREAM(streaming_sql_golden_row_value_source) WHERE (w, b) < (1, 3);

REFRESH FLOW streaming_sql_golden_row_value_filter_flow;

SELECT * FROM streaming_sql_golden_row_value_filter_sink ORDER BY id;

-- A stream-stream join on row values does not match NULL keys.
CREATE TABLE streaming_sql_golden_row_value_join_sink (l_id INT, r_id INT) USING parquet;

CREATE FLOW streaming_sql_golden_row_value_join_flow AS
INSERT INTO streaming_sql_golden_row_value_join_sink BY NAME
SELECT l.id AS l_id, r.id AS r_id
FROM STREAM(streaming_sql_golden_row_value_source) AS l
JOIN STREAM(streaming_sql_golden_row_value_source) AS r ON (l.w, l.b) = (r.w, r.b);

REFRESH FLOW streaming_sql_golden_row_value_join_flow;

SELECT * FROM streaming_sql_golden_row_value_join_sink ORDER BY l_id, r_id;

-- The legacy configuration compares row values as structs.
SET spark.sql.legacy.rowValueComparison.asStruct=true;

CREATE TABLE streaming_sql_golden_row_value_legacy_sink (
  id INT, eq BOOLEAN, lt BOOLEAN, is_null BOOLEAN, not_null BOOLEAN) USING parquet;

CREATE FLOW streaming_sql_golden_row_value_legacy_flow AS
INSERT INTO streaming_sql_golden_row_value_legacy_sink BY NAME
SELECT id, (w, b) = (1, 2) AS eq, (w, b) < (1, 3) AS lt, (w, b) IS NULL AS is_null,
  (w, b) IS NOT NULL AS not_null
FROM STREAM(streaming_sql_golden_row_value_source);

REFRESH FLOW streaming_sql_golden_row_value_legacy_flow;

SELECT * FROM streaming_sql_golden_row_value_legacy_sink ORDER BY id;

CREATE TABLE streaming_sql_golden_row_value_legacy_join_sink (l_id INT, r_id INT) USING parquet;

CREATE FLOW streaming_sql_golden_row_value_legacy_join_flow AS
INSERT INTO streaming_sql_golden_row_value_legacy_join_sink BY NAME
SELECT l.id AS l_id, r.id AS r_id
FROM STREAM(streaming_sql_golden_row_value_source) AS l
JOIN STREAM(streaming_sql_golden_row_value_source) AS r ON (l.w, l.b) = (r.w, r.b);

REFRESH FLOW streaming_sql_golden_row_value_legacy_join_flow;

SELECT * FROM streaming_sql_golden_row_value_legacy_join_sink ORDER BY l_id, r_id;

SET spark.sql.legacy.rowValueComparison.asStruct=false;

DROP TABLE streaming_sql_golden_row_value_source;
DROP TABLE streaming_sql_golden_row_value_sink;
DROP TABLE streaming_sql_golden_row_value_filter_sink;
DROP TABLE streaming_sql_golden_row_value_join_sink;
DROP TABLE streaming_sql_golden_row_value_legacy_sink;
DROP TABLE streaming_sql_golden_row_value_legacy_join_sink;
