-- Generators over arrays of OBJECT in streaming flows.
SET spark.sql.objectType.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_object_gen_source;
DROP TABLE IF EXISTS streaming_sql_golden_object_inline_sink;
DROP TABLE IF EXISTS streaming_sql_golden_object_inline_outer_sink;

CREATE TABLE streaming_sql_golden_object_gen_source (v INT) USING parquet;
INSERT INTO streaming_sql_golden_object_gen_source VALUES (1), (2), (3);

-- inline in the select list: one row for each array element.
CREATE TABLE streaming_sql_golden_object_inline_sink (v INT, a INT, b INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_inline_flow AS
INSERT INTO streaming_sql_golden_object_inline_sink BY NAME
SELECT v, inline(array(object('a', v, 'b', v * 10), object('a', v + 100, 'b', v * 20)))
FROM STREAM(streaming_sql_golden_object_gen_source);

REFRESH FLOW streaming_sql_golden_object_inline_flow;
SELECT v, a, b FROM streaming_sql_golden_object_inline_sink ORDER BY v, a;

-- LATERAL VIEW inline_outer: a NULL array gives one row of NULL attributes.
CREATE TABLE streaming_sql_golden_object_inline_outer_sink (v INT, a INT, b INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_inline_outer_flow AS
INSERT INTO streaming_sql_golden_object_inline_outer_sink BY NAME
SELECT v, a, b
FROM STREAM(streaming_sql_golden_object_gen_source)
LATERAL VIEW inline_outer(
  IF(v = 2, NULL, array(object('a', v, 'b', v * 10), object('a', v + 100, 'b', v * 20)))) t AS a, b;

REFRESH FLOW streaming_sql_golden_object_inline_outer_flow;
SELECT v, a, b FROM streaming_sql_golden_object_inline_outer_sink ORDER BY v, a;

DROP TABLE streaming_sql_golden_object_gen_source;
DROP TABLE streaming_sql_golden_object_inline_sink;
DROP TABLE streaming_sql_golden_object_inline_outer_sink;
