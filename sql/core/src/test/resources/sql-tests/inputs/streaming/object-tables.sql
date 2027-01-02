-- Streams between tables with OBJECT columns (SPARK-63483).
SET spark.sql.objectType.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_object_table_source;
DROP TABLE IF EXISTS streaming_sql_golden_object_table_sink;

CREATE TABLE streaming_sql_golden_object_table_source (
  id INT, o OBJECT<a INT, c CHAR(3)>, l ARRAY<OBJECT<k INT>>) USING parquet;
INSERT INTO streaming_sql_golden_object_table_source VALUES
  (1, object('a', 10, 'c', 'x'), array(object('k', 1), NULL)),
  (2, NULL, NULL);

CREATE TABLE streaming_sql_golden_object_table_sink (
  l ARRAY<OBJECT<k INT>>, o OBJECT<a INT, c CHAR(3)>, id INT, p OBJECT<b BIGINT>) USING parquet;

CREATE FLOW streaming_sql_golden_object_table_flow AS
INSERT INTO streaming_sql_golden_object_table_sink BY NAME
SELECT id, o, l, object('b', o.a + 1L) AS p
FROM STREAM(streaming_sql_golden_object_table_source);

REFRESH FLOW streaming_sql_golden_object_table_flow;
SELECT id, o, l, p, typeof(o) AS o_type, typeof(l) AS l_type
FROM streaming_sql_golden_object_table_sink ORDER BY id;

-- The second refresh only reads the new row.
INSERT INTO streaming_sql_golden_object_table_source VALUES
  (3, object('a', 30, 'c', 'z'), array());
REFRESH FLOW streaming_sql_golden_object_table_flow;
SELECT id, o, l, p FROM streaming_sql_golden_object_table_sink ORDER BY id;

-- The names of the attributes are checked as in a batch INSERT.
DROP TABLE IF EXISTS streaming_sql_golden_object_table_names_sink;
CREATE TABLE streaming_sql_golden_object_table_names_sink (
  o OBJECT<b INT, c CHAR(3)>) USING parquet;

CREATE FLOW streaming_sql_golden_object_table_names_flow AS
INSERT INTO streaming_sql_golden_object_table_names_sink BY NAME
SELECT o FROM STREAM(streaming_sql_golden_object_table_source);

REFRESH FLOW streaming_sql_golden_object_table_names_flow;

DROP TABLE streaming_sql_golden_object_table_names_sink;
DROP TABLE streaming_sql_golden_object_table_source;
DROP TABLE streaming_sql_golden_object_table_sink;
