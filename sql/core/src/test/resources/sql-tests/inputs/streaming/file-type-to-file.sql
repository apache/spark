-- TO_FILE and TRY_TO_FILE in a streaming query. The files do not exist, so that the results do
-- not depend on the machine: TRY_TO_FILE gives NULL, and TO_FILE fails the flow.
DROP TABLE IF EXISTS streaming_sql_golden_file_type_to_file_source;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_to_file_sink;
DROP TABLE IF EXISTS streaming_sql_golden_file_type_to_file_failed_sink;

CREATE TABLE streaming_sql_golden_file_type_to_file_source (id INT, path STRING) USING parquet;
INSERT INTO streaming_sql_golden_file_type_to_file_source
VALUES (1, '/no/such/dir/a.txt'), (2, NULL), (3, '/');

CREATE TABLE streaming_sql_golden_file_type_to_file_sink (id INT, f FILE EXTERNAL) USING parquet;

CREATE FLOW streaming_sql_golden_file_type_to_file_flow AS
INSERT INTO streaming_sql_golden_file_type_to_file_sink BY NAME
SELECT id, try_to_file(path) AS f
FROM STREAM(streaming_sql_golden_file_type_to_file_source);

REFRESH FLOW streaming_sql_golden_file_type_to_file_flow;

SELECT * FROM streaming_sql_golden_file_type_to_file_sink ORDER BY id;

CREATE TABLE streaming_sql_golden_file_type_to_file_failed_sink (id INT, f FILE EXTERNAL)
USING parquet;

CREATE FLOW streaming_sql_golden_file_type_to_file_failed_flow AS
INSERT INTO streaming_sql_golden_file_type_to_file_failed_sink BY NAME
SELECT id, to_file(path) AS f
FROM STREAM(streaming_sql_golden_file_type_to_file_source)
WHERE id = 1;

REFRESH FLOW streaming_sql_golden_file_type_to_file_failed_flow;

SELECT * FROM streaming_sql_golden_file_type_to_file_failed_sink ORDER BY id;

DROP TABLE streaming_sql_golden_file_type_to_file_source;
DROP TABLE streaming_sql_golden_file_type_to_file_sink;
DROP TABLE streaming_sql_golden_file_type_to_file_failed_sink;
