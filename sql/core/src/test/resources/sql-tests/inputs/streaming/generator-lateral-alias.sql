-- A generator in a streaming query that reads a lateral column alias of the same SELECT list.

DROP TABLE IF EXISTS streaming_sql_golden_generator_lateral_alias_source;
DROP TABLE IF EXISTS streaming_sql_golden_generator_lateral_alias_sink;

CREATE TABLE streaming_sql_golden_generator_lateral_alias_source
  (id INT, tags STRING) USING parquet;
INSERT INTO streaming_sql_golden_generator_lateral_alias_source VALUES (1, 'A,B'), (2, 'C');

CREATE TABLE streaming_sql_golden_generator_lateral_alias_sink
  (id INT, tag_list ARRAY<STRING>, tag STRING) USING parquet;

CREATE FLOW streaming_sql_golden_generator_lateral_alias_flow AS
INSERT INTO streaming_sql_golden_generator_lateral_alias_sink BY NAME
SELECT id, split(tags, ',') AS tag_list, explode(tag_list) AS tag
FROM STREAM(streaming_sql_golden_generator_lateral_alias_source);

REFRESH FLOW streaming_sql_golden_generator_lateral_alias_flow;

SELECT * FROM streaming_sql_golden_generator_lateral_alias_sink ORDER BY id, tag;

INSERT INTO streaming_sql_golden_generator_lateral_alias_source VALUES (3, 'D,E');

REFRESH FLOW streaming_sql_golden_generator_lateral_alias_flow;

SELECT * FROM streaming_sql_golden_generator_lateral_alias_sink ORDER BY id, tag;

DROP TABLE streaming_sql_golden_generator_lateral_alias_source;
DROP TABLE streaming_sql_golden_generator_lateral_alias_sink;
