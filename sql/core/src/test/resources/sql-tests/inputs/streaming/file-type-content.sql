-- The cast of a FILE to BINARY or STRING in a streaming query. The files do not exist, so that the
-- results do not depend on the machine: TRY_CAST gives NULL, and a CAST fails the flow.
--SET spark.sql.fileType.enabled = true
--SET spark.sql.ansi.enabled = true

DROP TABLE IF EXISTS streaming_sql_golden_file_type_content_source;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_content_sink;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_content_failed_sink;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_content_function_sink;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_content_nested_sink;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_content_nested_failed_sink;

CREATE TABLE streaming_sql_golden_file_type_content_source (id INT, f FILE EXTERNAL) USING parquet;
INSERT INTO streaming_sql_golden_file_type_content_source
SELECT 1, CAST(named_struct('uri', 'file:///no/such/dir/a.bin', 'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)
UNION ALL
SELECT 2, CAST(NULL AS FILE);

CREATE TABLE streaming_sql_golden_file_type_content_sink (id INT, b BINARY, s STRING) USING parquet;

CREATE FLOW streaming_sql_golden_file_type_content_flow AS
INSERT INTO streaming_sql_golden_file_type_content_sink BY NAME
SELECT id, TRY_CAST(f AS BINARY) AS b, TRY_CAST(f AS STRING) AS s
FROM STREAM(streaming_sql_golden_file_type_content_source);

REFRESH FLOW streaming_sql_golden_file_type_content_flow;

SELECT * FROM streaming_sql_golden_file_type_content_sink ORDER BY id;

CREATE TABLE streaming_sql_golden_file_type_content_failed_sink (id INT, b BINARY) USING parquet;

CREATE FLOW streaming_sql_golden_file_type_content_failed_flow AS
INSERT INTO streaming_sql_golden_file_type_content_failed_sink BY NAME
SELECT id, CAST(f AS BINARY) AS b
FROM STREAM(streaming_sql_golden_file_type_content_source);

REFRESH FLOW streaming_sql_golden_file_type_content_failed_flow;

CREATE TABLE streaming_sql_golden_file_type_content_function_sink (id INT, s STRING) USING parquet;

CREATE FLOW streaming_sql_golden_file_type_content_function_flow AS
INSERT INTO streaming_sql_golden_file_type_content_function_sink BY NAME
SELECT id, string(f) AS s
FROM STREAM(streaming_sql_golden_file_type_content_source);

REFRESH FLOW streaming_sql_golden_file_type_content_function_flow;

CREATE TABLE streaming_sql_golden_file_type_content_nested_sink
(id INT, a ARRAY<STRING>, s STRING) USING parquet;

CREATE FLOW streaming_sql_golden_file_type_content_nested_flow AS
INSERT INTO streaming_sql_golden_file_type_content_nested_sink BY NAME
SELECT id, TRY_CAST(array(f) AS ARRAY<STRING>) AS a,
  TRY_CAST(named_struct('f', f) AS STRING) AS s
FROM STREAM(streaming_sql_golden_file_type_content_source);

REFRESH FLOW streaming_sql_golden_file_type_content_nested_flow;
SELECT * FROM streaming_sql_golden_file_type_content_nested_sink ORDER BY id;

CREATE TABLE streaming_sql_golden_file_type_content_nested_failed_sink
(id INT, a ARRAY<BINARY>) USING parquet;

CREATE FLOW streaming_sql_golden_file_type_content_nested_failed_flow AS
INSERT INTO streaming_sql_golden_file_type_content_nested_failed_sink BY NAME
SELECT id, CAST(array(f) AS ARRAY<BINARY>) AS a
FROM STREAM(streaming_sql_golden_file_type_content_source);

REFRESH FLOW streaming_sql_golden_file_type_content_nested_failed_flow;

DROP TABLE streaming_sql_golden_file_type_content_nested_failed_sink;
DROP TABLE streaming_sql_golden_file_type_content_nested_sink;
DROP TABLE streaming_sql_golden_file_type_content_function_sink;
DROP TABLE streaming_sql_golden_file_type_content_source;
DROP TABLE streaming_sql_golden_file_type_content_sink;
DROP TABLE streaming_sql_golden_file_type_content_failed_sink;
